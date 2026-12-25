# Rancangan: ribuan database dalam satu writer

Status: disetujui 2026-12-25, dengan usulan (a) untuk keempat keputusan di
bawah. Tahap 0 sampai 3 selesai; tahap 4 hanya kalau diperlukan.

## Tujuan

Satu program melayani satu database per tenant, sampai puluhan ribu tenant,
dengan replikasi. Hari ini (v0.0.1) setiap database yang direplikasi butuh
port, koneksi dan thread sendiri, dan harus terus terbuka.

Sasaran untuk satu writer:

- 50.000 database di disk, 1.000 di antaranya aktif bersamaan.
- Satu port, berapa pun jumlah databasenya.
- Jumlah thread bergantung pada jumlah replica, bukan jumlah database.
- Tenant yang diam tidak memakai thread, koneksi atau file terbuka.

Di luar rancangan ini: membagi tenant ke banyak writer, memindahkan tenant
antar mesin, backup ke object storage, dan failover otomatis. Bagian
"Sesudahnya" menjelaskan apa yang sudah disiapkan untuk itu.

Anggapan yang belum dipastikan: 1.000 tenant aktif bersamaan cukup, dan
sebagian besar database kecil (di bawah 100 MB).

## Yang diukur

macOS arm64, build release, 1.000 database berisi 200 baris, mesin sedang
dipakai pekerjaan lain (load 28 sampai 40). Angka di mesin tenang bisa lebih
baik; Linux belum diukur.

| | tanpa replikasi | sebagai writer |
|---|---|---|
| Membuka lagi, p50 / p99 | 1,9 / 7,4 ms | 3,6 / 15,9 ms |
| Query pertama, p50 / p99 | 0,07 / 0,59 ms | 0,10 / 1,42 ms |
| Menutup, p50 / p99 | 0,3 / 1,3 ms | 0,9 / 5,6 ms |
| Memori per database terbuka | ±300 KB | ±270 KB |
| File terbuka per database | 5 | 6 |
| Thread per database | 0 | 1, ditambah 1 per replica |
| Disk per database | ±20 KB | ±24 KB |
| Buka, query, tutup dari 8 thread | ±1.300/detik | ±710/detik |

Kesimpulannya:

- **Membuka saat dipakai itu layak.** Harganya beberapa milidetik, sekali
  per tenant yang baru aktif.
- **Membuka semuanya tidak layak.** 50.000 database terbuka berarti sekitar
  15 GB memori dan 300.000 file (hitungan dari tabel, tidak dicoba).
- **Setiap pembukaan membocorkan ±0,5 KB, dan itu bisa dihindari.** Lihat
  "Kebocoran memori" di bawah.

### Kebocoran memori

`BEGIN IMMEDIATE` dan `BEGIN CONCURRENT` yang pertama di sebuah koneksi
membuat database sementara. `turso_core` 0.8.4 menyimpannya di file baru dan
mencatatnya di daftar global (`DATABASE_MANAGER`), yang tidak pernah dibuang:
554 byte per koneksi, bukan per transaksi. Dengan `PRAGMA temp_store =
memory` database sementara tidak masuk daftar itu, dan sisanya 32 byte.

Pengaturan itu juga membuat sort dan hash join tidak lagi dialihkan ke disk
kalau besar. Karena itu ia hanya dipakai `Turso.Databases`, yang databasenya
kecil dan sering dibuka. `Turso.connect` membuka sekali dan memakai ulang
koneksinya, jadi tidak berubah.

## Bentuk untuk pengguna

Tambahan satu modul, `Turso.Databases`: sebuah folder berisi banyak
database. `Turso.connect` untuk satu database tetap ada.

```rescript
let tenants = Turso.Databases.connect(
  "data/tenants",
  ~replication=Turso.Writer({listen: "0.0.0.0:7400", token}),
  ~prepare=db => db->Query.migrate(Tenant.schema),
  ~maxOpen=1000,
  ~idleMs=300000,
)?

tenants->Turso.Databases.create("acme")?

let notes = tenants->Turso.Databases.use("acme", db =>
  db->Query.all(Tenant.notes)
)?
```

Di replica hanya `~replication` yang berbeda:
`Turso.Replica({writer: "10.0.0.1:7400", token})`.

| Fungsi | Arti |
|---|---|
| `connect(folder, ...)` | membuka folder; database di dalamnya belum dibuka |
| `use(name, f)` | membuka database kalau belum terbuka, lalu menjalankan `f` |
| `has(name)` | apakah database itu ada, misalnya untuk menjawab 404 |
| `create(name)` | membuat database; error kalau sudah ada. Hanya di writer |
| `remove(name)` | menunggu yang memakai, lalu menghapus database di sini dan di replica. Hanya di writer |
| `names(~after=?, ~limit=?)` | nama database, terurut, sehalaman demi sehalaman |
| `prepareAll(~atOnce=8)` | menjalankan `~prepare` untuk semua database, dan memberi yang gagal |
| `status()` | jumlah database, yang terbuka dan yang dipakai; dengan replikasi juga replica dan yang tertinggal |
| `close()` | menutup semuanya |

Aturannya:

- **`use` tidak membuat database.** Nama yang tidak ada adalah error, supaya
  salah ketik atau subdomain sembarangan tidak membuat file.
- **Selama `f` berjalan, database tidak ditutup.** Tandanya ikut hidup pada
  nilai native-nya, sehingga lepas juga kalau `f` panic, dan tetap ada kalau
  `db` disimpan di luar `f`.
- **`~maxOpen`** membatasi yang terbuka. Kalau penuh, yang paling lama diam
  ditutup. Kalau semuanya sedang dipakai, `use` menunggu sampai 30 detik lalu
  error. Saat mulai, program menaikkan batas file terbuka sampai batas keras
  sistem, dan menolak `~maxOpen` yang tidak muat dengan pesan yang menyebut
  angkanya.
- **`~idleMs`** (default 5 menit) menutup database yang diam.
- **Nama** hanya `a-z`, `0-9`, `-` dan `_`, 1 sampai 64 karakter, diawali
  huruf atau angka. Nama dari luar jadi tidak bisa keluar dari folder, dan
  dua nama tidak bertabrakan di sistem file yang mengabaikan huruf besar.

`Turso.position`, `Turso.waitFor` dan `Turso.replication` berlaku pada `db`
di dalam `use`, tanpa perubahan. Posisi memuat id database, jadi cookie milik
satu tenant ditolak di tenant lain.

### Database master

Master cukup database biasa di folder yang sama, misalnya `master`, jadi ia
direplikasi lewat port yang sama. Isinya ditentukan aplikasi. Sarankan kolom
`home` (alamat writer) sejak awal, walau isinya masih sama semua.

Tidak ada transaksi yang mencakup dua database, dan replica bisa menerima
baris master sebelum database tenant-nya. Urutannya jadi:

- **Membuat:** `create`, isi awal, baru baris di master.
- **Menghapus:** baris di master, baru `remove`.

Kalau program mati di tengah, yang tersisa adalah database tanpa baris di
master. Itu tidak terlihat pengguna dan bisa dibersihkan dengan `names`.

## Migrasi

`~prepare` dijalankan writer pada `use` pertama setiap database sejak program
mulai. Pemanggil lain untuk database itu menunggu. Kalau gagal, `use`
mengembalikan error-nya, tenant lain tidak terganggu, dan `use` berikutnya
mencoba lagi.

Akibatnya, sesudah deploy ada tenant yang skemanya masih lama. Di writer itu
tidak terlihat, karena `use` memigrasi dulu. Di replica terlihat:
`Query.migrate` di sana menunggu writer 5 detik lalu gagal. Karena itu, saat
skema berubah:

1. Deploy writer.
2. Writer menjalankan `prepareAll()`. Membuka 50.000 database saja memakan
   ±70 detik pada angka di atas, ditambah waktu migrasinya.
3. Deploy replica.

## Di disk

```
data/tenants/
  group                 id folder ini, dan kunci: satu program per folder
  removed               id log dan nama database yang dihapus
  3f/acme.db            database (3f: awal SHA-256 dari namanya)
  3f/acme.db-wal
  3f/acme.db-log
  3f/acme.db-replication/
```

256 subfolder menjaga setiap folder tetap ribuan file, bukan ratusan ribu.

**Log yang disimpan.** Sekarang writer menyimpan sampai 64 MB log per
database; untuk 50.000 database batas itu 3,2 TB. Batas barunya adalah ukuran
database itu sendiri, paling banyak `keep`. Di atas itu, mengirim salinan
memang lebih murah daripada mengirim log.

## Protokol, versi 3

Satu koneksi per replica, dipakai bersama semua database. Pembukaannya tetap:
TLS kalau ada, lalu bukti token dua arah. Sesudah itu setiap database yang
diikuti punya nomor aliran, supaya namanya tidak dikirim berulang.

| Dari replica | |
|---|---|
| `Follow {stream, name, at}` | ikuti database ini, dari posisi ini |
| `Unfollow {stream}` | berhenti mengikuti |
| `Took {stream, bytes}` | sekian byte sudah diterapkan |
| `Where {name}` | di mana writer sekarang? Nomor alirannya nomor tanya |
| `Have {names}` | database yang ada di disk replica, saat menyambung |

| Dari writer | |
|---|---|
| `Copy`, `Piece`, `Frames`, `At` | seperti sekarang, ditambah `stream`; `Copy` memuat id log database itu |
| `Answer {at}` | jawaban `Where`, di nomor tanyanya |
| `Unknown {stream}` | tidak ada database bernama itu |
| `Removed {stream}` | database yang dipunyai replica itu dihapus |
| `Lost {stream, why}` | aliran berakhir karena kesalahan di writer |
| `Buried {name, id}` | database yang dihapus, menurut id log-nya: jawaban `Have`, lalu setiap ada penghapusan |
| `Beat` | setiap detik, sekali per koneksi, bukan per database |

**Adil antar tenant.** Setiap commit menandai databasenya di antrean koneksi.
Pengirim bergiliran, satu potongan per database. Setiap database boleh punya
paling banyak 1 MB yang belum di-`Took`, dan satu potongan paling besar 256 KB.
Kalau koneksi itu hanya punya satu aliran, batasnya 4 MB dan 1 MB, karena tidak
ada yang menunggu. Jadi salinan 1 GB milik satu tenant,
atau satu database yang lambat diterapkan, tidak menahan yang lain.

**`ready`.** `Where` dikirim lewat koneksi yang sama dengan nomor tanya, dan
hanya jawaban untuk nomor itu yang dihitung. Setelah mesin bangun dari
suspend, koneksi lama yang mati tidak menjawab dalam 1 detik, sehingga
`ready` salah dan replica menyambung ulang. Jaminan yang ada sekarang tetap berlaku.

**Satu token per folder.** Nama ada di dalam pesan, jadi replica tidak bisa
salah menyalin tenant karena salah port. Pemegang token bisa membaca semua
tenant di folder itu, sama seperti pemegang disknya.

### Kenapa bukan subdomain

Nama tenant bisa juga dibawa lewat SNI, seperti situs web. Itu mewajibkan
TLS dan DNS, dan tetap satu koneksi per database. Nama di dalam pesan
memberi hasil yang sama tanpa keduanya. Subdomain tetap cocok di sisi HTTP,
untuk memilih nama yang diberikan ke `use`.

## Writer

- **Thread:** satu yang menerima koneksi, dan dua per replica (membaca dan
  mengirim).
- **Mesin dan log dipisah.** `Log` (posisi dan file log) sudah bisa dibuka
  tanpa mesin Turso. Kalau sebuah database diam, mesinnya ditutup, tetapi
  replica tetap bisa mengikutinya: selama mesin tertutup tidak ada yang
  menulis, jadi posisinya pasti tidak berubah. `Where` dan `Frames` dijawab
  dari `Log` saja.
- **Salinan** membuka mesin dulu, seperti sekarang, supaya checkpoint
  tertahan selama file dibaca.
- **Salinan bersamaan** paling banyak 4 per replica, karena masing-masing
  menahan satu mesin terbuka. Salinan yang 60 detik tidak diambil replica
  dihentikan. `remove` tidak menunggu salinan: `Copy` baru di aliran yang sama
  berarti salinan sebelumnya batal.
- **Menutup karena diam** tidak menunggu replica. Menunggu sampai 5 detik
  hanya saat program berhenti, satu kali untuk semuanya.

## Replica

- **Thread:** dua untuk koneksi, dan sejumlah pekerja (jumlah inti, paling
  banyak 8) yang menerapkan log. Satu database dikerjakan satu pekerja pada
  satu waktu, jadi urutannya terjaga.
- **Yang diikuti hanya yang dipakai.** `use` pertama mengirim `Follow`; kalau
  belum ada filenya, writer mengirim salinan, dan `use` selesai begitu
  replica sejauh writer. Sesudah diam selama `~idleMs`, replica mengirim
  `Unfollow` dan menutup databasenya, tetapi filenya tetap ada.
- **Folder sendiri.** Folder yang sudah berisi database lain ditolak, karena
  salinan dari writer akan menimpanya. Tandanya baris `replica` di `group`.
- **`has`** bertanya ke writer kalau databasenya tidak ada di replica, karena
  tenant yang belum pernah dibuka di sana tetap ada.
- **Satu koneksi penerap per database**, dipakai ulang antar pesan. Membuatnya
  untuk setiap pesan membocorkan ±0,9 KB per commit, juga di `Turso.connect`
  sampai v0.0.1; lihat "Kebocoran memori". Sisanya ±0,5 KB setiap kali database
  dibuka lagi lalu menerima perubahan, karena sesi `turso_sync_engine` memulai
  transaksi pertamanya sendiri.
- **`use` berikutnya** melanjutkan dari posisi terakhir. Kalau writer sedang
  tidak ada, replica menjawab dari file yang ada dengan `ready` salah.
- **Akibatnya, replica bukan cadangan lengkap.** Tenant yang tidak pernah
  dibuka di sana tidak ada di sana. Mode "ikuti semua" adalah tahap 4.

### Penghapusan

Replica hanya menghapus file kalau writer mengirim `Removed`. Writer mencatat
database yang dihapus di `removed` menurut id log-nya, sebelum filenya dihapus,
dan mengirim `Removed` hanya kalau id yang dipunyai replica ada di sana. Id itu
acak dan milik satu database saja, jadi id folder tidak perlu diperiksa lagi.
`Unknown` tidak menghapus apa pun. Tanpa aturan ini, writer yang
menyala dengan volume kosong akan membuat semua replica menghapus datanya.

Saat menyambung, replica mengirim nama database yang ada di disknya (`Have`),
sehingga tenant yang dihapus ketika replica mati juga ikut terhapus. Sesudah itu
writer mengabarkan setiap penghapusan (`Buried`), juga untuk database yang
sedang tidak diikuti. Di replica, database yang masih dipakai dihapus begitu
dilepas, dan `use` yang baru ditolak sejak kabar itu datang. Database yang
dihapus lalu dibuat lagi dengan nama sama punya id baru, jadi replica
mengambil salinan baru.

## Urutan kerja

Setiap tahap bisa digabung sendiri dan punya test.

0. **Kebocoran `turso_core`.** Selesai: `PRAGMA temp_store = memory`. Tahap 1
   memastikannya dengan test: memori tetap ±19 MB selama 100.000 kali
   buka-tutup (macOS arm64, 2026-12-25).
1. **`Turso.Databases` tanpa replikasi.** Selesai: folder, nama, `use`, `has`,
   `create`, `remove`, `~maxOpen`, `~idleMs`, `~prepare`, `prepareAll`. Berguna
   sendiri untuk aplikasi satu mesin. Daftar `removed` dan id folder baru
   dibuat di tahap 2, karena hanya replica yang membutuhkannya.
2. **Protokol versi 3 dan writer.** Selesai: satu port, koneksi bersama,
   giliran, batas 1 MB, mesin terpisah dari log, daftar `removed` dan id folder
   (`native/src/turso/hub.rs`). `Turso.connect` memakai protokol yang sama
   dengan satu aliran. Selama replica folder belum ada, yang menguji writer
   folder adalah replica buatan test.
3. **Replica.** Selesai: ikuti yang dipakai, pekerja, `ready`, penghapusan
   (`native/src/turso/feed.rs`).
4. **Mode "ikuti semua"** untuk cadangan, kalau diperlukan.

Diterima kalau, di Linux dengan 1 writer dan 2 replica:

- 50.000 database di disk dan 1.000 aktif: thread di writer paling banyak 10,
  memori paling banyak 600 MB.
- Waktu dari commit sampai terbaca di replica, p99, tidak lebih dari 20%
  lebih lambat daripada v0.0.1 dengan satu database.
- Selama satu tenant menerima salinan 1 GB, p99 tenant lain tetap di bawah
  100 ms.
- Writer dimatikan paksa berulang kali saat 1.000 tenant menulis: tidak ada
  tulisan yang sudah dijawab yang hilang, dan tidak ada baris yang masuk ke
  tenant lain.
- Semua test v0.0.1 lolos, dengan dan tanpa TLS.

Yang terukur (Linux arm64 di Docker, writer dan satu replica sungguhan dalam
satu proses, 2026-12-25; mesin juga dipakai pekerjaan lain):

| | 2.000 di disk | 50.000 di disk |
|---|---|---|
| `use` pertama di replica, 1.000 tenant, p50 / p99 | 43 / 92 ms | 39 / 142 ms |
| Dari commit sampai terbaca, p50 / p99 | 0,2 / 2,1 ms | 1,4 / 9,5 ms |
| Sama, selama salinan 1 GB, p50 / p99 | 0,3 / 0,9 ms | 4,4 / 75 ms |
| Thread writer / replica | 3 / 10 | 3 / 10 |
| Memori keduanya bersama, 1.000 aktif di masing-masing | 1,0 GB | 1,0 GB |

`kill -9` tiga kali saat menulis lolos dengan 1.000 tenant (macOS;
`a_writer_killed_loses_no_tenant_a_row` dengan `TENANTS=1000`, 40 kalau tidak
disebut). Belum diukur: memori writer sendiri, perbandingan 20% dengan v0.0.1,
dua replica folder sungguhan sekaligus, dan Linux x86-64.

## Risiko

- **TLS dengan dua thread.** `rustls` memakai satu state untuk membaca dan
  mengirim. Pembaca harus menunggu soket di luar kuncinya; kalau tidak,
  pengirim ikut tertahan. Ini bagian yang paling mudah salah.
- **Satu koneksi untuk semua.** Paket yang hilang menahan semua tenant di
  replica itu sesaat. Diterima, karena writer dan replica biasanya di
  jaringan yang sama.
- **Satu writer** tetap satu titik berhenti, seperti sekarang. Database yang
  jauh lebih sibuk dari yang lain juga tetap berbagi disk dengannya.
- **`app.db` dan `app.sqlite` dalam satu folder** berbagi file log di Turso.
  Tidak terjadi di sini, karena semua nama berakhiran `.db`.

## Keputusan

Disetujui Damaera, 2026-12-25: (a) untuk semuanya.

1. **Replica mengikuti yang mana?**
   - (a) Hanya yang dipakai; "ikuti semua" menyusul di tahap 4.
   - (b) Semua sejak awal: replica jadi cadangan lengkap, tetapi disk setiap
     replica memuat semua tenant.
   - **Usulan:** (a), kalau replica dipakai untuk mempercepat baca. (b), kalau
     tujuan utamanya cadangan.
2. **Migrasi kapan?**
   - (a) Saat database dibuka, dengan `prepareAll` untuk menyelesaikan
     sisanya.
   - (b) Semua saat program mulai, sebelum melayani.
   - **Usulan:** (a). Dengan (b) setiap restart menunggu semua tenant, dan
     satu tenant yang gagal menahan semuanya.
3. **`Turso.connect` ikut protokol baru?**
   - (a) Ya, sebagai folder berisi satu database. Hanya ada satu protokol,
     tetapi writer dan replica harus naik versi bersamaan.
   - (b) Tidak; dua protokol dirawat berdampingan.
   - **Usulan:** (a).
4. **`use` untuk nama yang belum ada?**
   - (a) Error; database dibuat dengan `create`.
   - (b) Dibuat otomatis.
   - **Usulan:** (a).

## Sesudahnya: banyak writer

Dengan kolom `home` di master, aplikasi memilih writer dari baris tenant-nya:
satu `Turso.Databases` per writer yang dikenal. Memindahkan tenant berarti
menyalinnya ke writer baru, menghentikan tulisan sebentar, mengejar sisa log,
lalu mengganti `home`. Potongan `Copy` dan `Frames` di atas sudah cukup untuk
itu; yang belum ada adalah menghentikan tulisan satu database dengan aman.
