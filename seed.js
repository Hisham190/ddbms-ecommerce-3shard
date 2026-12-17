const BASE_URL = process.env.BASE_URL || 'http://localhost:3000';

const REGIONS = ['Jawa', 'Sumatera', 'Kalimantan', 'Sulawesi'];
const PRODUCTS = [
  { id: 1, name: 'Laptop Ultrabook', price: 9000000 },
  { id: 2, name: 'Mouse Wireless', price: 150000 },
  { id: 3, name: 'Keyboard Mechanical', price: 450000 },
  { id: 4, name: 'Monitor 24 Inch', price: 1850000 },
  { id: 5, name: 'Headset Gaming', price: 320000 }
];

async function postJson(path, body) {
  const res = await fetch(`${BASE_URL}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  const data = await res.json().catch(() => ({}));
  return { ok: res.ok, status: res.status, data };
}

(async () => {
  console.log('1. Mengisi 100 data customers + accounts...');
  for (let i = 1; i <= 100; i++) {
    const res = await postJson('/customers', {
      id: i,
      name: `Pelanggan_${i}`,
      region: REGIONS[i % REGIONS.length],
      initial_balance: 1000
    });
    if (!res.ok && res.status !== 409) {
      console.error(`Gagal customer ${i}:`, res.data);
    }
  }

  console.log('2. Mengisi 5 produk referensi (replikasi penuh ke semua shard)...');
  for (const p of PRODUCTS) {
    const res = await postJson('/products', p);
    if (!res.ok && res.status !== 409) {
      console.error(`Gagal produk ${p.id}:`, res.data);
    }
  }

  console.log('3. Mengisi contoh pesanan (orders)...');
  const sampleOrders = [
    { customer_id: 1, product_id: 2, qty: 2 },
    { customer_id: 7, product_id: 3, qty: 1 },
    { customer_id: 12, product_id: 5, qty: 1 }
  ];
  for (const o of sampleOrders) {
    await postJson('/orders', o);
  }

  const statsRes = await fetch(`${BASE_URL}/stats`);
  const stats = await statsRes.json();
  console.log('Seeding selesai! Ringkasan Cluster:');
  console.log(JSON.stringify(stats, null, 2));
})();
