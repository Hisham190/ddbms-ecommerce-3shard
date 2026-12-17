# DDBMS E-Commerce (3-Shard PostgreSQL + Node.js)

Aplikasi web e-commerce berbasis **Distributed Database Management System (DDBMS)** dengan 3 shard PostgreSQL, fragmentasi horizontal (hash sharding), replikasi penuh tabel referensi, query single-shard & scatter-gather, agregasi lintas shard, transaksi Two-Phase Commit (2PC), serta pengujian kegagalan node dan benchmark `autocannon`.

## Prasyarat
- **Docker & Docker Compose** (disarankan menggunakan `postgres:16-alpine` yang ringan)
- **Node.js 18+**

## Cara Menjalankan (3 Shard)

1. **Jalankan 3 kontainer PostgreSQL shard:**
   ```bash
   docker compose up -d
   docker compose ps
   ```
2. **Pasang dependensi Node.js:**
   ```bash
   npm install
   ```
3. **Jalankan server API & Web UI:**
   ```bash
   npm start
   ```
   Buka browser ke: `http://localhost:3000`
4. **Isi data awal (100 pelanggan, 5 produk, contoh pesanan):**
   ```bash
   npm run seed
   ```

## Pengujian Kegagalan Node (CAP / PACELC)

Matikan `shard3` untuk menguji toleransi kegagalan:
```bash
docker compose stop shard3
```
Lalu uji endpoint:
- `GET http://localhost:3000/customers/7` (cek shard tujuan)
- `GET http://localhost:3000/customers` (scatter-gather: mengembalikan `206 Partial Content` jika sebagian shard mati)
- `GET http://localhost:3000/products` (tetap `200 OK` berkat failover replika -> AP)
- `POST http://localhost:3000/products` (gagal `503` karena 2PC butuh semua replika -> CP)
- `POST http://localhost:3000/transfer` (lintas shard dengan shard mati gagal `503` -> CP)

Nyalakan kembali:
```bash
docker compose start shard3
```

## Simulasi In-Doubt Transaction (2PC Crash)
Di PowerShell:
```powershell
$env:COMMIT_DELAY=15000; node server.js
```
Kirim `POST /transfer` lintas shard, lalu tekan `Ctrl+C` dalam 15 detik. Periksa transaksi menggantung di PostgreSQL:
```bash
docker compose exec shard1 psql -U postgres -d shop -c "SELECT gid, prepared FROM pg_prepared_xacts;"
```

## Benchmark Perbandingan 1, 2, dan 3 Shard

Untuk membandingkan konfigurasi 1, 2, dan 3 shard dengan bersih:
```powershell
# 1. Reset volume & jalankan dengan SHARD_COUNT=1 (lalu ulangi untuk 2 dan 3)
docker compose down -v
docker compose up -d
$env:SHARD_COUNT=1; node server.js
```
Di terminal baru, isi data (`node seed.js`) lalu jalankan:
```bash
npx autocannon -c 20 -d 15 http://localhost:3000/customers/7
npx autocannon -c 20 -d 15 http://localhost:3000/customers
npx autocannon -c 20 -d 15 http://localhost:3000/products
```
Ulangi dengan `$env:SHARD_COUNT=2` dan `$env:SHARD_COUNT=3`.
