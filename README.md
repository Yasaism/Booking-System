# BookSeat — Booking System (Golang + HTML)

## Cara Menjalankan

```bash
go run cmd/main.go
# lalu buka http://localhost:8080
```

## Cara Menjalankan Test

```bash
# dengan Go race detector aktif
go test -race -v ./internal/booking/
```

---

## Arsitektur Pencegahan Kecacatan

### 1. Race Condition Prevention — Serialized Worker
```
Request → Channel (buffered 256) → Single Goroutine processLoop() → Mutasi Data
```
Semua operasi `Book` dan `Cancel` dikirim ke `bookCh` / `cancelCh`.
Satu goroutine `processLoop` adalah satu-satunya yang mengubah data seat.
**Tidak ada dua request yang bisa menyentuh seat yang sama secara bersamaan.**

### 2. Optimistic Locking (Versi Data)
Setiap seat punya field `version int64` yang naik setiap kali diubah.
Client mengirim `version` yang diharapkan; server menolak jika sudah berbeda.
Mencegah **lost update** (dua request membaca data lama, keduanya "menang").

### 3. Idempotency Key
Client menghasilkan UUID unik per percobaan (`idk-<timestamp>-<random>`).
Server menyimpan hasil di cache 10 menit.
Request duplikat (retry jaringan) mengembalikan hasil yang sama, tidak memproses ulang.

### 4. Rate Limiting — Token Bucket
Setiap pelanggan mendapat bucket: burst 10, refill 2 req/detik.
Request yang melewati batas mendapat HTTP 429 Too Many Requests.

### 5. Context Timeout
Setiap request dibatasi 5 detik via `context.WithTimeout`.
Mencegah goroutine menggantung selamanya bila worker sibuk.

### 6. RWMutex untuk Baca-Tulis
`ListSeats` (baca) menggunakan `RLock` sehingga banyak reader bisa berjalan paralel.
`doBook` / `doCancel` (tulis) menggunakan `Lock` eksklusif.

### 7. Graceful Shutdown
`signal.Notify` menangkap SIGINT/SIGTERM.
Server menyelesaikan request aktif (maks 10 detik) sebelum berhenti.
`store.Shutdown()` menutup channel worker dengan benar.

---

## Struktur Proyek

```
booking-system/
├── cmd/
│   └── main.go                  # Entry point, graceful shutdown
├── internal/
│   ├── booking/
│   │   ├── store.go             # Core engine: Store, rate limiter, idempotency cache
│   │   └── store_test.go        # Race, idempotency, optimistic lock tests
│   └── handler/
│       └── handler.go           # HTTP handler layer
├── static/
│   └── index.html               # Frontend UI
└── go.mod
```

## Endpoint API

| Method | Path          | Keterangan                        |
|--------|---------------|-----------------------------------|
| GET    | /api/seats    | Daftar semua kursi                |
| POST   | /api/book     | Pesan kursi                       |
| POST   | /api/cancel   | Batalkan reservasi                |
| GET    | /api/stats    | Statistik total booking & error   |
| GET    | /             | Frontend HTML                     |

### POST /api/book
```json
{
  "seat_id":       "A3",
  "customer_name": "Budi Santoso",
  "idemp_key":     "idk-1716000000-abc123",
  "version":       1
}
```

### POST /api/cancel
```json
{
  "seat_id": "A3",
  "version": 2
}
```
