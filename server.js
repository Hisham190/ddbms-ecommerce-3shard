const express = require('express');
const crypto = require('crypto');
const path = require('path');
const { Pool } = require('pg');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Konfigurasi jumlah shard aktif: 1, 2, atau 3 (default 3)
// Berguna untuk benchmark perbandingan 1 vs 2 vs 3 shard
const SHARD_COUNT = Math.min(3, Math.max(1, Number(process.env.SHARD_COUNT || 3)));
const SHARD_PORTS = [5433, 5434, 5435].slice(0, SHARD_COUNT);
const COMMIT_DELAY = Number(process.env.COMMIT_DELAY || 0);

const shards = SHARD_PORTS.map((port, idx) => {
  const pool = new Pool({
    host: process.env.DB_HOST || 'localhost',
    port,
    user: 'postgres',
    password: 'secret',
    database: 'shop',
    max: 10,
    connectionTimeoutMillis: 2000,
    idleTimeoutMillis: 10000
  });
  pool.on('error', (err) => {
    console.error(`[Shard ${idx}] Pool error:`, err.message);
  });
  return pool;
});

// Fungsi Hash Sharding (MD5 mod N)
function getShardIndex(key) {
  const hashHex = crypto.createHash('md5').update(String(key)).digest('hex').slice(0, 8);
  return parseInt(hashHex, 16) % shards.length;
}

// Helper async handler
const h = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

// ============================================================
// 1. HEALTH & STATISTIK CLUSTER (Scatter-Gather)
// ============================================================
app.get('/health', h(async (req, res) => {
  const status = await Promise.all(
    shards.map(async (db, idx) => {
      try {
        await db.query('SELECT 1');
        return { shard: idx, port: SHARD_PORTS[idx], status: 'UP' };
      } catch (err) {
        return { shard: idx, port: SHARD_PORTS[idx], status: 'DOWN', error: err.message };
      }
    })
  );
  res.json({
    shard_count: shards.length,
    nodes: status
  });
}));

app.get('/stats', h(async (req, res) => {
  const perShard = await Promise.all(
    shards.map(async (db, idx) => {
      try {
        const [custRes, accRes, ordRes, prodRes] = await Promise.all([
          db.query('SELECT COUNT(*)::int AS count FROM customers'),
          db.query('SELECT COALESCE(SUM(balance), 0)::numeric AS total_balance FROM accounts'),
          db.query('SELECT COUNT(*)::int AS count FROM orders'),
          db.query('SELECT COUNT(*)::int AS count FROM products')
        ]);
        return {
          shard: idx,
          port: SHARD_PORTS[idx],
          status: 'UP',
          customers: custRes.rows[0].count,
          total_balance: Number(accRes.rows[0].total_balance),
          orders: ordRes.rows[0].count,
          products_replica: prodRes.rows[0].count
        };
      } catch (err) {
        return {
          shard: idx,
          port: SHARD_PORTS[idx],
          status: 'DOWN',
          error: err.message
        };
      }
    })
  );

  const totalCustomers = perShard.reduce((sum, s) => sum + (s.customers || 0), 0);
  const totalBalance = perShard.reduce((sum, s) => sum + (s.total_balance || 0), 0);
  const totalOrders = perShard.reduce((sum, s) => sum + (s.orders || 0), 0);

  res.json({
    shard_count: shards.length,
    total_customers: totalCustomers,
    total_balance: totalBalance,
    total_orders: totalOrders,
    per_shard: perShard
  });
}));

// ============================================================
// 2. CUSTOMERS & ACCOUNTS (Single-Shard & Scatter-Gather)
// ============================================================

// Tambah customer + akun awal (Single-shard atomic transaction)
app.post('/customers', h(async (req, res) => {
  const { id, name, region = 'Jawa', initial_balance = 1000 } = req.body;
  if (id === undefined || !name) {
    return res.status(400).json({ error: 'Field id dan name wajib diisi' });
  }

  const shardIdx = getShardIndex(id);
  const client = await shards[shardIdx].connect();
  try {
    await client.query('BEGIN');
    const custRes = await client.query(
      'INSERT INTO customers (id, name, region) VALUES ($1, $2, $3) RETURNING *',
      [Number(id), name, region]
    );
    const accRes = await client.query(
      'INSERT INTO accounts (customer_id, balance) VALUES ($1, $2) RETURNING balance',
      [Number(id), Number(initial_balance)]
    );
    await client.query('COMMIT');
    res.status(201).json({
      shard: shardIdx,
      ...custRes.rows[0],
      balance: Number(accRes.rows[0].balance)
    });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    if (err.code === '23505') {
      return res.status(409).json({ error: `Customer ID ${id} sudah ada di shard ${shardIdx}` });
    }
    throw err;
  } finally {
    client.release();
  }
}));

// Query satu shard berdasarkan shard key (id)
app.get('/customers/:id', h(async (req, res) => {
  const id = Number(req.params.id);
  if (Number.isNaN(id)) {
    return res.status(400).json({ error: 'ID customer harus berupa angka' });
  }

  const shardIdx = getShardIndex(id);
  const result = await shards[shardIdx].query(
    `SELECT c.id, c.name, c.region, a.balance
     FROM customers c
     JOIN accounts a ON a.customer_id = c.id
     WHERE c.id = $1`,
    [id]
  );

  if (result.rows.length === 0) {
    return res.status(404).json({ error: 'Customer tidak ditemukan', shard: shardIdx });
  }

  res.json({
    shard: shardIdx,
    ...result.rows[0],
    balance: Number(result.rows[0].balance)
  });
}));

// Query scatter-gather semua customer (tanpa shard key)
// Menggunakan allSettled agar tetap bisa melihat perilaku jika ada shard mati (partial/fail)
app.get('/customers', h(async (req, res) => {
  const results = await Promise.allSettled(
    shards.map(async (db, idx) => {
      const r = await db.query(
        `SELECT c.id, c.name, c.region, a.balance
         FROM customers c
         JOIN accounts a ON a.customer_id = c.id`
      );
      return r.rows.map((row) => ({
        shard: idx,
        ...row,
        balance: Number(row.balance)
      }));
    })
  );

  const failedShards = [];
  const rows = [];
  results.forEach((r, idx) => {
    if (r.status === 'fulfilled') {
      rows.push(...r.value);
    } else {
      failedShards.push({ shard: idx, error: r.reason.message });
    }
  });

  rows.sort((a, b) => a.id - b.id);

  // Jika ada shard mati, kembalikan status 206 Partial Content (AP behavior) atau info error
  if (failedShards.length > 0 && rows.length === 0) {
    return res.status(503).json({ error: 'Semua shard tidak tersedia', failed_shards: failedShards });
  }

  res.status(failedShards.length > 0 ? 206 : 200).json({
    total: rows.length,
    partial: failedShards.length > 0,
    failed_shards: failedShards,
    data: rows
  });
}));

// Agregasi lintas shard: Total saldo seluruh sistem (Map-Reduce)
app.get('/total-balance', h(async (req, res) => {
  // Fase MAP: kirim agregasi SUM ke setiap shard secara paralel
  const parts = await Promise.all(
    shards.map(async (db, idx) => {
      const r = await db.query('SELECT COALESCE(SUM(balance), 0) AS s, COUNT(*)::int AS c FROM accounts');
      return {
        shard: idx,
        subtotal: Number(r.rows[0].s),
        accounts: r.rows[0].c
      };
    })
  );

  // Fase REDUCE: gabungkan hasil parsial di koordinator
  const total = parts.reduce((acc, p) => acc + p.subtotal, 0);
  res.json({
    total,
    per_shard: parts
  });
}));

// ============================================================
// 3. PRODUCTS (Full Replication + Failover Read + 2PC Write)
// ============================================================

// Baca produk dari replika acak dengan automatic failover (AP)
app.get('/products', h(async (req, res) => {
  const order = [...shards.keys()].sort(() => Math.random() - 0.5);
  const errors = [];

  for (const idx of order) {
    try {
      const r = await shards[idx].query('SELECT id, name, price FROM products ORDER BY id');
      return res.json({
        served_by_shard: idx,
        data: r.rows.map((p) => ({ ...p, price: Number(p.price) }))
      });
    } catch (err) {
      errors.push({ shard: idx, error: err.message });
    }
  }

  res.status(503).json({ error: 'Semua replika produk tidak tersedia', details: errors });
}));

// Tambah produk ke SEMUA shard secara atomik menggunakan 2PC (CP)
app.post('/products', h(async (req, res) => {
  const { id, name, price } = req.body;
  if (id === undefined || !name || price === undefined) {
    return res.status(400).json({ error: 'Field id, name, dan price wajib diisi' });
  }

  const txBase = `prod_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const participants = [];

  try {
    // Fase 1: PREPARE di semua shard
    for (let i = 0; i < shards.length; i++) {
      const client = await shards[i].connect();
      const gid = `${txBase}_s${i}`;
      participants.push({ shardIdx: i, client, gid, prepared: false });

      await client.query('BEGIN');
      await client.query(
        'INSERT INTO products (id, name, price) VALUES ($1, $2, $3)',
        [Number(id), name, Number(price)]
      );
      await client.query(`PREPARE TRANSACTION '${gid}'`);
      participants[i].prepared = true;
    }

    // Fase 2: COMMIT PREPARED di semua shard
    for (const p of participants) {
      await p.client.query(`COMMIT PREPARED '${p.gid}'`);
      p.client.release();
    }

    res.status(201).json({
      message: 'Produk berhasil direplikasi ke semua shard secara atomik (2PC)',
      replicated_shards: shards.length,
      product: { id: Number(id), name, price: Number(price) }
    });
  } catch (err) {
    // Rollback semua partisipan jika ada satu saja yang gagal
    for (const p of participants) {
      try {
        if (p.prepared) {
          await p.client.query(`ROLLBACK PREPARED '${p.gid}'`);
        } else {
          await p.client.query('ROLLBACK');
        }
      } catch (_) {
        // Abaikan error rollback sekunder
      } finally {
        p.client.release();
      }
    }
    const status = err.code === '23505' ? 409 : 503;
    res.status(status).json({
      error: 'Replikasi produk dibatalkan (2PC Abort)',
      detail: err.message
    });
  }
}));

// ============================================================
// 4. ORDERS (Single-Shard Local JOIN dengan Replicated Products)
// ============================================================
app.post('/orders', h(async (req, res) => {
  const { customer_id, product_id, qty } = req.body;
  if (!customer_id || !product_id || !qty || qty <= 0) {
    return res.status(400).json({ error: 'customer_id, product_id, dan qty (>0) wajib diisi' });
  }

  const shardIdx = getShardIndex(customer_id);
  const client = await shards[shardIdx].connect();

  try {
    await client.query('BEGIN');

    // Ambil harga produk langsung dari replika lokal di shard yang sama
    const prodRes = await client.query('SELECT id, name, price FROM products WHERE id = $1', [Number(product_id)]);
    if (prodRes.rows.length === 0) {
      throw Object.assign(new Error('Produk tidak ditemukan'), { statusCode: 404 });
    }

    const totalPrice = Number(prodRes.rows[0].price) * Number(qty);

    // Potong saldo customer di shard yang sama
    const accRes = await client.query(
      'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 RETURNING balance',
      [totalPrice, Number(customer_id)]
    );
    if (accRes.rows.length === 0) {
      throw Object.assign(new Error('Customer tidak ditemukan di shard ini'), { statusCode: 404 });
    }

    // Simpan order di shard yang sama
    const ordRes = await client.query(
      `INSERT INTO orders (customer_id, product_id, qty, total_price)
       VALUES ($1, $2, $3, $4) RETURNING *`,
      [Number(customer_id), Number(product_id), Number(qty), totalPrice]
    );

    await client.query('COMMIT');
    res.status(201).json({
      shard: shardIdx,
      order: {
        ...ordRes.rows[0],
        product_name: prodRes.rows[0].name,
        total_price: Number(ordRes.rows[0].total_price)
      },
      remaining_balance: Number(accRes.rows[0].balance)
    });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    if (err.code === '23514') {
      return res.status(400).json({ error: 'Saldo tidak mencukupi untuk membuat pesanan' });
    }
    res.status(err.statusCode || 500).json({ error: err.message });
  } finally {
    client.release();
  }
}));

// Daftar pesanan dengan JOIN lokal di setiap shard lalu scatter-gather
app.get('/orders', h(async (req, res) => {
  const parts = await Promise.all(
    shards.map(async (db, idx) => {
      const r = await db.query(
        `SELECT o.id, o.customer_id, c.name AS customer_name,
                o.product_id, p.name AS product_name, o.qty, o.total_price, o.created_at
         FROM orders o
         JOIN customers c ON c.id = o.customer_id
         JOIN products p ON p.id = o.product_id
         ORDER BY o.created_at DESC`
      );
      return r.rows.map((row) => ({
        shard: idx,
        ...row,
        total_price: Number(row.total_price)
      }));
    })
  );

  const allOrders = parts.flat().sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
  res.json({ total: allOrders.length, data: allOrders });
}));

// ============================================================
// 5. TRANSFER SALDO LINTAS SHARD (Two-Phase Commit / 2PC)
// ============================================================
app.post('/transfer', h(async (req, res) => {
  const fromId = Number(req.body.from);
  const toId = Number(req.body.to);
  const amount = Number(req.body.amount);

  if (!fromId || !toId || !amount || amount <= 0 || fromId === toId) {
    return res.status(400).json({ error: 'Parameter from, to (berbeda), dan amount (>0) harus valid' });
  }

  const fromShard = getShardIndex(fromId);
  const toShard = getShardIndex(toId);

  // Kasus 1: Kedua akun berada di shard yang SAMA (transaksi lokal ACID biasa)
  if (fromShard === toShard) {
    const client = await shards[fromShard].connect();
    try {
      await client.query('BEGIN');
      const d = await client.query(
        'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 RETURNING balance',
        [amount, fromId]
      );
      if (d.rows.length === 0) throw Object.assign(new Error('Akun pengirim tidak ditemukan'), { statusCode: 404 });

      const c = await client.query(
        'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
        [amount, toId]
      );
      if (c.rows.length === 0) throw Object.assign(new Error('Akun penerima tidak ditemukan'), { statusCode: 404 });

      await client.query('COMMIT');
      return res.json({
        mode: 'local-acid',
        shard: fromShard,
        from: { id: fromId, balance: Number(d.rows[0].balance) },
        to: { id: toId, balance: Number(c.rows[0].balance) },
        amount
      });
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      if (err.code === '23514') {
        return res.status(400).json({ error: 'Saldo pengirim tidak mencukupi' });
      }
      return res.status(err.statusCode || 500).json({ error: err.message });
    } finally {
      client.release();
    }
  }

  // Kasus 2: Kedua akun di shard BERBEDA -> Two-Phase Commit (2PC)
  const txId = `xfer_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const gidFrom = `${txId}_from_s${fromShard}`;
  const gidTo = `${txId}_to_s${toShard}`;

  let clientFrom, clientTo;
  let fromPrepared = false;
  let toPrepared = false;

  try {
    clientFrom = await shards[fromShard].connect();
    clientTo = await shards[toShard].connect();

    // --- FASE 1: PREPARE (Voting) ---
    await clientFrom.query('BEGIN');
    const debitRes = await clientFrom.query(
      'UPDATE accounts SET balance = balance - $1 WHERE customer_id = $2 RETURNING balance',
      [amount, fromId]
    );
    if (debitRes.rows.length === 0) {
      throw Object.assign(new Error(`Akun pengirim ${fromId} tidak ditemukan`), { statusCode: 404 });
    }
    await clientFrom.query(`PREPARE TRANSACTION '${gidFrom}'`);
    fromPrepared = true;

    await clientTo.query('BEGIN');
    const creditRes = await clientTo.query(
      'UPDATE accounts SET balance = balance + $1 WHERE customer_id = $2 RETURNING balance',
      [amount, toId]
    );
    if (creditRes.rows.length === 0) {
      throw Object.assign(new Error(`Akun penerima ${toId} tidak ditemukan`), { statusCode: 404 });
    }
    await clientTo.query(`PREPARE TRANSACTION '${gidTo}'`);
    toPrepared = true;

    // Simulasi jeda koordinator untuk pengujian in-doubt transaction (Modul 4)
    if (COMMIT_DELAY > 0) {
      console.log(`[2PC] Menunggu ${COMMIT_DELAY}ms sebelum COMMIT PREPARED (${gidFrom}, ${gidTo})...`);
      await new Promise((r) => setTimeout(r, COMMIT_DELAY));
    }

    // --- FASE 2: COMMIT PREPARED ---
    await Promise.all([
      clientFrom.query(`COMMIT PREPARED '${gidFrom}'`),
      clientTo.query(`COMMIT PREPARED '${gidTo}'`)
    ]);

    res.json({
      mode: '2pc',
      tx_id: txId,
      from: { id: fromId, shard: fromShard, balance: Number(debitRes.rows[0].balance) },
      to: { id: toId, shard: toShard, balance: Number(creditRes.rows[0].balance) },
      amount
    });
  } catch (err) {
    // Penanganan kegagalan: ABORT / ROLLBACK PREPARED di semua partisipan
    if (clientFrom) {
      try {
        if (fromPrepared) await clientFrom.query(`ROLLBACK PREPARED '${gidFrom}'`);
        else await clientFrom.query('ROLLBACK');
      } catch (_) {}
    }
    if (clientTo) {
      try {
        if (toPrepared) await clientTo.query(`ROLLBACK PREPARED '${gidTo}'`);
        else await clientTo.query('ROLLBACK');
      } catch (_) {}
    }

    if (err.code === '23514') {
      return res.status(400).json({ error: 'Saldo pengirim tidak mencukupi (2PC Voting NO -> Abort)' });
    }
    res.status(err.statusCode || 503).json({
      error: 'Transaksi lintas shard gagal dan dibatalkan (2PC Abort)',
      detail: err.message
    });
  } finally {
    if (clientFrom) clientFrom.release();
    if (clientTo) clientTo.release();
  }
}));

// Global error handler
app.use((err, req, res, next) => {
  console.error('[Server Error]', err.message);
  res.status(500).json({ error: 'Terjadi kesalahan pada server atau koneksi shard', detail: err.message });
});

const PORT = Number(process.env.PORT || 3000);
app.listen(PORT, () => {
  console.log(`DDBMS E-Commerce API berjalan di http://localhost:${PORT} (Active Shards: ${SHARD_COUNT})`);
});
