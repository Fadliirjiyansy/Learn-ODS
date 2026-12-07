# Learning Path: Flink Java untuk Orang SQL
### Studi kasus: Operational Data Store (ODS) streaming untuk bank

## Cara membaca dokumen ini

Setiap kali ada **konsep pemrograman, konsep Flink, atau potongan kode**, penjelasannya dibagi tiga:

> 🧒 **Versi anak 10 tahun**: perumpamaan sehari-hari supaya idenya "nyantol" dulu.

**Versi teknis**: arti sebenarnya, dengan istilah yang akan kamu dengar di tim.

**Padanan SQL**: kalau ada, ini bentuk yang sudah kamu kenal.

Bagian lain (arsitektur, cara menjalankan, rencana belajar) ditulis dengan bahasa teknis biasa.

Tanda **📝 10.x** artinya ada catatan tambahan dari sesi tanya jawab di **Bagian 10**.

Latihan untuk menguji diri ada di **Bagian 11 — Challenge** (paling bawah).

---

## Bagian 0 — Posisi kamu di arsitektur

```
SIBS / ASCEND / WMS ──► Qlik (CDC) ──► ┃ Kafka ──► Flink on GKE ──► AlloyDB (ODS) ┃ ──► Apigee/Cloud Run ──► OCTO, CRM, ...
                                        ┗━━━━━━━━━━━━ BAGIAN KAMU ━━━━━━━━━━━━━━━━┛
```

| Komponen           | Fungsi                                                                                                                                         |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| SIBS, ASCEND, WMS  | Sistem sumber (core banking, dll.)                                                                                                             |
| Qlik Replicate     | CDC (*Change Data Capture*): membaca log database sumber dan mengirim setiap INSERT/UPDATE/DELETE sebagai pesan, tanpa membebani sistem sumber |
| **Kafka**          | Penampung pesan yang tahan lama dan berurutan per partisi                                                                                      |
| **Flink**          | Memproses pesan secara *streaming*: parsing, validasi, transformasi, lalu menulis ke ODS                                                       |
| **AlloyDB (ODS)**  | Database (kompatibel PostgreSQL) berisi kondisi **terkini** data operasional, dioptimasi untuk dibaca banyak aplikasi                          |
| Apigee / Cloud Run | Lapisan API untuk aplikasi konsumen                                                                                                            |

Tanggung jawabmu: **Kafka ➜ Flink ➜ AlloyDB**.

### Versi laptop (untuk belajar)

Qlik Replicate berlisensi dan tidak bisa dijalankan lokal, jadi di laptop kita memakai pengganti
yang open source dengan konsep yang sama:

```
sibs-db (Postgres) ──► Debezium (Kafka Connect) ──► Kafka ──► Flink ──► postgres-db (ODS)
   pengganti SIBS        pengganti Qlik                                    pengganti AlloyDB
```

| Produksi            | Laptop                           | Container                               |
| ------------------- | -------------------------------- | --------------------------------------- |
| SIBS (core banking) | Postgres berisi tabel `accounts` | `sibs-db`                               |
| Qlik Replicate      | Debezium di atas Kafka Connect   | `kafka-connect`                         |
| Kafka               | Kafka                            | `kafka`                                 |
| Flink on GKE        | Flink                            | `flink-jobmanager`, `flink-taskmanager` |
| AlloyDB             | Postgres                         | `postgres-db`                           |

Yang berbeda antara Qlik dan Debezium hanya **format pesan JSON**-nya. Saat pindah ke produksi,
yang perlu diubah hanya bagian *parsing* (CREATE TABLE sumber di Step 3 dan parser di Step 4).
Contoh perkiraan format Qlik tetap disimpan di `scripts/sample-data/qlik-format-reference.txt`.
📝 10.22 (alur lengkap), 📝 10.23 (scope Data Engineer)

---

## Bagian 1 — Strategi: SQL di dalam Java

"Flink Java" **tidak** berarti semua logika harus ditulis dalam Java murni. Flink punya 3 lapisan API,
dan semuanya dipanggil dari program Java:

| Lapisan                                           | Bentuknya                            | Kapan dipakai                                                            |
| ------------------------------------------------- | ------------------------------------ | ------------------------------------------------------------------------ |
| **Flink SQL** (`tEnv.executeSql("...")`)          | SQL biasa                            | ±80% kebutuhan ODS: filter, cast, join, upsert, agregasi                 |
| **Table API** (`table.select(...).where(...)`)    | SQL yang ditulis sebagai method Java | Query yang perlu dibentuk secara dinamis                                 |
| **DataStream API** (`stream.map(...).keyBy(...)`) | Java "murni"                         | Parsing custom, validasi rumit, routing pesan rusak, logika state khusus |

**Rekomendasi:** proyeknya Java (bisa di-build jadi jar, di-test, masuk Git, di-deploy ke GKE),
isinya sebisa mungkin SQL. Turun ke DataStream hanya jika SQL tidak cukup.
Step 2 dan Step 3 di repo ini adalah contohnya.

---

## Bagian 2 — Konsep inti Flink

### 2.1 Batch vs Streaming

> 🧒 **Batch** itu seperti mencuci piring **seminggu sekali**: piring kotor ditumpuk dulu, lalu
> dicuci sekaligus. **Streaming** itu mencuci **setiap piring langsung setelah dipakai**. Dapur
> selalu bersih, tapi harus ada orang yang **selalu siaga** di dapur.

**Teknis:** query di database berjalan sekali lalu selesai. Query di Flink **tidak pernah selesai**:
setiap ada data baru, hasilnya langsung diperbarui. Karena itu job Flink disebut *long-running job*.

**Padanan SQL:** bayangkan `SELECT ... FROM tabel` yang otomatis dijalankan ulang setiap ada baris
baru, tapi hanya memproses baris barunya saja.

### 2.2 Source ➜ Transformasi ➜ Sink

> 🧒 Seperti **pipa air**: ada **keran** (sumber air), **saringan** di tengah (membersihkan air),
> dan **ember** di ujung (tempat air ditampung). Air mengalir terus dari keran ke ember.

**Teknis:** setiap job Flink punya bentuk yang sama:
1. **Source**: tempat data dibaca (Kafka)
2. **Transformasi**: data diolah (filter, ubah format, gabung)
3. **Sink**: tempat hasil ditulis (AlloyDB/Postgres)

**Padanan SQL:** `INSERT INTO sink SELECT ... FROM source WHERE ...`

### 2.3 Changelog: +I, -U, +U, -D

> 🧒 Bayangkan **papan skor sepak bola**. Saat ada gol, petugas tidak membuat papan baru. Dia
> **menghapus** angka lama "1-0" lalu **menulis** angka baru "2-0". Flink juga begitu: dia tidak
> mengirim seluruh tabel baru, tapi mengirim **instruksi perubahan**: "hapus yang ini, tulis yang itu".

**Teknis:** hasil query streaming adalah aliran perubahan:

| Kode | Arti |
|---|---|
| `+I` | Insert baris baru |
| `-U` | Update: hapus versi lama |
| `+U` | Update: tulis versi baru |
| `-D` | Delete |

Data CDC dari Debezium (dan Qlik) pada dasarnya juga changelog (INSERT/UPDATE/DELETE).

### 2.4 Upsert

> 🧒 Seperti **buku absen kelas**. Kalau nama "Budi" **sudah ada**, guru cukup mengganti
> keterangannya ("hadir" ➜ "sakit"). Kalau nama itu **belum ada**, guru menulis baris baru.
> Hasilnya: **satu nama, selalu satu baris**.

**Teknis:** *upsert* = update kalau key sudah ada, insert kalau belum. Ini jantung ODS: selalu
menyimpan versi terbaru per primary key. Jika tabel sink di Flink punya `PRIMARY KEY`, connector
JDBC otomatis menulis dengan upsert.

**Padanan SQL (PostgreSQL):**
```sql
INSERT INTO ods_account (account_no, balance) VALUES ('1001', 2000000)
ON CONFLICT (account_no) DO UPDATE SET balance = EXCLUDED.balance;
```

### 2.5 Idempoten

> 🧒 Menekan **tombol lift lantai 5** sekali atau sepuluh kali, lift tetap ke **lantai 5**. Itu
> idempoten. Beda dengan **memasukkan koin ke celengan**: masukkan dua kali, isinya bertambah dua
> kali. Itu **tidak** idempoten.

**Teknis:** operasi idempoten memberikan hasil yang sama walaupun dijalankan berulang kali. Ini
penting karena setelah job restart, Flink bisa memproses ulang beberapa pesan yang sama.

- `SET balance = 2000000` ➜ idempoten ✅ (aman diulang)
- `SET balance = balance + 500000` ➜ **tidak** idempoten ❌ (saldo jadi dobel kalau diulang)

### 2.6 State

> 🧒 Kamu diminta **menghitung mobil merah** yang lewat di depan rumah. Kamu harus **mengingat
> angka terakhir** di kepala ("sudah 7"), supaya waktu mobil merah berikutnya lewat kamu bisa bilang
> "8". Angka yang kamu ingat itu namanya **state**.

**Teknis:** *state* adalah "ingatan" Flink di antara data yang datang. `SUM` per user, deduplikasi,
dan window semuanya butuh state. State bisa tumbuh besar, jadi harus dipikirkan sejak awal.

**Padanan SQL:** `SELECT user_id, SUM(nominal) ... GROUP BY user_id` di Flink membuat state berisi total sementara untuk **setiap** user_id.
📝 10.17 (SQL mana yang memakai state)

### 2.7 Checkpoint

> 🧒 Seperti **save game**. Kalau listrik mati saat main game, kamu lanjut dari save terakhir,
> tidak mulai dari level 1. Flink melakukan "save game" otomatis setiap beberapa detik.

**Teknis:** *checkpoint* adalah snapshot berkala dari state **dan** posisi baca Kafka (offset).
Jika job crash, Flink melanjutkan dari checkpoint terakhir. Pesan setelah checkpoint itu akan
dibaca ulang, sehingga **sink harus idempoten** (lihat 2.5). Di kode: `env.enableCheckpointing(10_000)`
(setiap 10 detik). Wajib di production.

**Savepoint** = checkpoint yang dibuat manual, misalnya sebelum upgrade versi job.

### 2.8 Partisi Kafka dan urutan pesan

> 🧒 Di supermarket ada **3 antrean kasir**. Di **dalam satu antrean**, urutannya pasti: yang
> datang duluan dilayani duluan. Tapi **antar antrean** tidak ada jaminan: orang di antrean 2 bisa
> selesai lebih dulu daripada orang di antrean 1 yang datang lebih awal.

**Teknis:** topic Kafka dibagi menjadi beberapa **partisi**. Urutan hanya dijamin di dalam satu
partisi. Kafka memilih partisi berdasarkan **message key**. Karena itu **key harus = primary key**
(misalnya `account_no`): semua perubahan untuk rekening yang sama masuk ke partisi yang sama, dan
urutannya terjaga. 📝 10.13 (partition, offset, key), 📝 10.14 (lag)

### 2.9 keyBy

> 🧒 Di **kantor pos**, surat dipilah berdasarkan alamat. Semua surat untuk "Rumah 1001" **selalu**
> dibawa oleh tukang pos yang sama. Jadi surat-surat untuk rumah itu tidak tertukar urutannya, dan
> tukang posnya bisa **ingat** cerita rumah itu (state).

**Teknis:** `keyBy(c -> c.accountNo)` mengirim semua data dengan key yang sama ke worker (subtask)
yang sama. Fungsinya: (1) urutan per key terjaga, (2) state bisa disimpan per key.

**Padanan SQL:** `GROUP BY account_no` atau `PARTITION BY account_no`.

### 2.10 Parallelism

> 🧒 **1 kasir** melayani 100 orang itu lama. **4 kasir** jauh lebih cepat, asal setiap pelanggan
> tahu harus antre di kasir mana.

**Teknis:** satu job dipecah menjadi beberapa salinan yang berjalan bersamaan (*subtask*). Setiap
subtask butuh 1 *task slot*. Di docker-compose kita, TaskManager punya **2 slot**.

### 2.11 Event time, processing time, dan watermark

> 🧒 Nenek menulis surat hari **Senin** (*event time*), tapi suratnya baru **sampai hari Kamis**
> (*processing time*). Kalau kamu ingin tahu "surat apa saja yang ditulis hari Senin", kamu harus
> melihat **tanggal di surat**, bukan tanggal surat itu sampai.
>
> **Watermark** itu seperti guru yang bilang: *"Semua PR yang dikerjakan sebelum jam 10 pasti sudah
> terkumpul. Sekarang saya mulai menilai."* Guru tidak bisa menunggu selamanya.

**Teknis:**
- *Event time* = kapan transaksi terjadi di core banking.
- *Processing time* = kapan Flink menerimanya.
- *Watermark* = penanda dari Flink bahwa data sampai waktu X dianggap sudah lengkap, sehingga
  perhitungan untuk periode itu boleh ditutup. Data yang datang setelahnya disebut *late data*.

### 2.12 Window

> 🧒 Kamu menghitung anak yang masuk gerbang sekolah, tapi **per 1 menit**: menit pertama 12 anak,
> menit kedua 30 anak. Setiap menit seperti **kotak** sendiri yang diisi lalu ditutup.

**Teknis:** *window* membagi stream yang tak berujung menjadi potongan waktu supaya bisa
diagregasi. *Tumbling* = kotak tidak tumpang tindih; *sliding* = kotak bisa tumpang tindih;
*session* = kotak berdasarkan jeda aktivitas.

**Padanan SQL (Flink):**
```sql
SELECT account_no, window_start, COUNT(*) AS jumlah_trx
FROM TABLE(TUMBLE(TABLE transaksi, DESCRIPTOR(trx_time), INTERVAL '1' MINUTE))
GROUP BY account_no, window_start, window_end;
```

### 2.13 Pesan "basi" (out-of-order)

> 🧒 Kamu menerima dua surat dari teman: surat **tanggal 10** datang lebih dulu, lalu surat
> **tanggal 5** datang belakangan karena tersangkut di pos. Kalau kamu selalu percaya **surat yang
> datang terakhir**, kamu akan percaya berita yang sudah lama. Yang benar: **lihat tanggalnya**.

**Teknis:** upsert biasa berarti "pesan yang **datang** terakhir menang". Yang benar untuk ODS
adalah "data yang **paling baru** menang". Solusinya: bandingkan nomor urut perubahan
(Debezium: `source.lsn`; Qlik: `changeSequence`) dan tolak pesan yang lebih tua. Step 4 melakukannya
di **database** (`WHERE` di perintah upsert). Step 3 versi awal tidak punya pengaman; versi sekarang
memakai **Top-N** di Flink (tugas minggu 4, lihat 6.7). 📝 10.15, 📝 10.16, 📝 10.17

### 2.14 CDC dan Debezium

> 🧒 Setiap database punya **buku harian rahasia** (namanya *WAL*, Write-Ahead Log). Sebelum
> mengubah data apa pun, database menulis dulu di buku harian ini: "jam 09.05 saldo 1001 diubah".
> **Debezium** itu seperti **teman yang diizinkan membaca buku harian itu**. Dia tidak mengganggu
> database yang sedang bekerja. Setiap ada tulisan baru, dia menyalinnya ke kartu pos dan menaruhnya
> di Kafka.
>
> Setiap kartu pos berisi **foto sebelum** (`before`) dan **foto sesudah** (`after`), seperti foto
> kamar sebelum dan sesudah dirapikan.

**Teknis:** *CDC (Change Data Capture)* membaca log transaksi database, bukan men-query tabel.
Akibatnya hampir tidak membebani database sumber, dan tidak ada perubahan yang terlewat.

Bentuk pesan Debezium:
```json
{ "before": { "account_no": "1001", "balance": "1500000.00", ... },
  "after":  { "account_no": "1001", "balance": "1250000.00", ... },
  "source": { "lsn": 26794480, "table": "accounts", ... },
  "op": "u" }
```

| `op` | Arti | `before` | `after` |
|---|---|---|---|
| `r` | *read*: **snapshot** awal, data yang sudah ada saat connector pertama kali dijalankan | null | isi baris |
| `c` | *create*: INSERT | null | baris baru |
| `u` | UPDATE | baris lama | baris baru |
| `d` | DELETE | baris terakhir sebelum dihapus | null |

Istilah lain yang akan kamu temui:
- **LSN** (*Log Sequence Number*): nomor halaman di buku harian. Selalu naik, jadi bisa dipakai
  untuk menentukan perubahan mana yang lebih baru.
- **Replication slot**: "pembatas buku" milik Debezium, supaya database tahu sampai mana Debezium
  sudah membaca dan tidak membuang log yang belum dibaca.
- **`REPLICA IDENTITY FULL`**: pengaturan tabel supaya `before` berisi **seluruh** kolom, bukan
  hanya primary key. Sudah diatur di `scripts/sibs/01-init-sibs.sql`.
- **Kafka Connect**: "colokan" standar untuk memindahkan data dari/ke Kafka. Debezium adalah salah
  satu *connector* yang dipasang di Kafka Connect.
- **Tombstone**: pesan dengan *value* kosong (null). Debezium mengirimnya setelah DELETE kalau
  `tombstones.on.delete = true` (nilai default; di config kita dimatikan). 📝 10.9
- **Nama topic** dibuat Debezium dengan pola `<topic.prefix>.<schema>.<tabel>`, jadi
  `sibs.public.accounts`. 📝 10.12

---

## Bagian 3 — Java secukupnya

Yang perlu dipelajari hanya hal-hal di bawah ini. Spring, design pattern, inheritance rumit, dan
multithreading manual **belum perlu**.

### 3.1 Class dan object

> 🧒 **Class** itu **cetakan kue**. **Object** itu **kue** yang dibuat dari cetakan tersebut.
> Dari satu cetakan bisa dibuat banyak kue, masing-masing dengan isi berbeda.

```java
AccountChange c = new AccountChange();   // "new" = mencetak satu kue baru dari cetakan
c.accountNo = "1001";                    // mengisi kue tersebut
```

### 3.2 Method `main`

> 🧒 **Pintu depan rumah.** Ketika program dijalankan, komputer selalu masuk lewat pintu ini dulu.

```java
public static void main(String[] args) { ... }   // args = pesan tambahan dari luar, mis. "--kafka.topic x"
```
📝 10.1 (cara membaca baris Java), 📝 10.4 (dari mana `args` berasal), 📝 10.5 (`String[]` vs `DataStream<String>`)

### 3.3 Tipe data dan uang

> 🧒 Setiap kotak penyimpanan punya **label isi**: kotak "teks", kotak "angka bulat", kotak
> "ya/tidak". Kamu tidak boleh memasukkan teks ke kotak angka.
>
> Untuk **uang**, jangan pakai `double`. `double` itu seperti **penggaris dari karet**: kelihatannya
> pas, tapi bisa melar sedikit. Pakai `BigDecimal`, yang seperti **penggaris besi**: tepat sampai
> sen terakhir.

| Java | SQL | Contoh |
|---|---|---|
| `String` | `VARCHAR`/`STRING` | `"1001"` |
| `int` / `long` | `INT` / `BIGINT` | `20`, `20L` |
| `boolean` | `BOOLEAN` | `true` |
| `BigDecimal` | `DECIMAL(18,2)` | saldo rekening |
| ~~`double`~~ | ~~`DOUBLE`~~ | **jangan untuk uang**: `0.1 + 0.2 = 0.30000000000000004` |

### 3.4 POJO (satu baris data)

> 🧒 POJO itu **formulir kosong** dengan kolom-kolom: nomor rekening, saldo, status. Satu formulir
> yang sudah **diisi** = satu baris data.

**Padanan SQL:** definisi `CREATE TABLE`. Lihat `AccountChange.java`.

### 3.5 Lambda `x -> ...`

> 🧒 Lambda itu **instruksi singkat di sticky note** yang kamu tempel ke mesin:
> *"untuk setiap n, kalikan 10000"*. Kamu tidak perlu membuat buku manual lengkap, cukup satu
> kalimat.

```java
n -> n * 10000          // baca: "untuk setiap n, hasilkan n kali 10000"
c -> c.accountNo        // baca: "untuk setiap c, ambil nomor rekeningnya"
(ps, c) -> { ... }      // lambda dengan 2 input dan beberapa baris
```
📝 10.6 (siapa yang memberi `ps` dan `c`, dan bentuk lengkap lambda)

### 3.6 Generics `<...>`

> 🧒 **Label di kardus**: "Kardus ini **hanya** berisi buku". `DataStream<String>` artinya
> "aliran yang isinya **hanya** teks". Kalau kamu salah memasukkan isi, Java langsung protes
> sebelum program dijalankan.

### 3.7 Method chaining `.a().b().c()`

> 🧒 **Kereta api dengan gerbong.** Data naik di gerbong pertama, diproses, lalu pindah ke gerbong
> berikutnya, terus sampai ujung.

```java
angka.filter(...)   // gerbong 1: saring
     .map(...);     // gerbong 2: ubah bentuk
```

### 3.8 `try / catch`

> 🧒 **Jaring pengaman di bawah pemain akrobat.** Kalau pemainnya jatuh (error), dia tidak
> langsung celaka; jaring menangkapnya dan pertunjukan tetap jalan.

```java
try {
    // kode yang mungkin gagal, misalnya membaca JSON rusak
} catch (Exception e) {
    // apa yang dilakukan kalau gagal: catat di log, lewati pesannya
}
```

### 3.9 `package` dan `import`

> 🧒 `package` = **alamat rumah** sebuah class. `import` = **meminjam alat dari tetangga**: "saya
> mau pakai `KafkaSource` dari rumah `org.apache.flink.connector.kafka...`".

### 3.10 Text block `"""..."""`

> 🧒 **Kertas panjang** untuk menulis banyak baris sekaligus, tanpa harus menyambung potongan kertas.
> Sangat cocok untuk menulis SQL di dalam Java.

### 3.11 Maven, `pom.xml`, dan jar

> 🧒 `pom.xml` = **daftar belanja** (library apa saja yang dibutuhkan). Maven = **orang yang pergi
> belanja** dan merakit semuanya. **Jar** = **kotak bekal** yang berisi semua kode dan siap
> dikirim ke Flink.
>
> Scope `provided` = **"tidak perlu bawa sendok, di kantin sudah ada."** Library itu sudah tersedia
> di cluster Flink, jadi tidak ikut dimasukkan ke kotak bekal.

**Penting:** Flink menjalankan **jar**, bukan file `.java`. Setiap kali `.java` diubah: build ulang ➜
cancel job lama ➜ jalankan lagi. 📝 10.19

### 3.12 Membaca error Java (stack trace)

> 🧒 Stack trace itu seperti **jejak kaki** yang menunjukkan jalan sampai ke lubang tempat kamu
> jatuh. Lubang aslinya biasanya ada di **jejak paling bawah**.

**Teknis:** cari baris `Caused by:` yang **paling bawah**. Di situ penyebab sebenarnya.

**Tools:** IntelliJ IDEA Community (gratis) + JDK 17. Tekan `Ctrl+Space` untuk melihat saran
method. Sangat membantu kalau belum hafal Java.

---

## Bagian 4 — Bedah kode, baris per baris

### Step 1 — `HelloStream.java`: bentuk dasar setiap job

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
```
> 🧒 Menyalakan **mesin pabrik**. Belum ada yang diproduksi, mesinnya baru dinyalakan.

```java
DataStream<Long> angka = env.fromSequence(1, 20);
```
> 🧒 Memasang **keran** yang mengalirkan angka 1 sampai 20.

```java
.filter(n -> n * 10000 >= 50000)
.map(n -> "Transaksi #" + n + " nominal Rp" + (n * 10000));
```
> 🧒 `filter` = **saringan**: hanya angka yang nominalnya ≥ 50.000 yang boleh lewat.
> `map` = **mesin cetak label**: setiap angka diubah menjadi kalimat.

**Padanan SQL:** `WHERE n * 10000 >= 50000` dan kolom di `SELECT`.

```java
hasil.print();
env.execute("Step 1 - Hello Stream");
```
> 🧒 Semua baris sebelumnya hanya **menggambar rencana pabrik** di kertas. `execute()` adalah
> **tombol START**. Tanpa tombol ini, tidak ada yang terjadi sama sekali.

**Teknis:** ini disebut *lazy execution*. Flink menyusun rencana eksekusi (*job graph*) dulu,
lalu menjalankannya saat `execute()` dipanggil.

### Step 2 — `SqlInJava.java`: SQL kamu, dibungkus Java

```java
TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.inStreamingMode());
tEnv.executeSql(""" CREATE TABLE ... """);
tEnv.executeSql(""" INSERT INTO sink_postgres SELECT ... GROUP BY user_id """);
```
> 🧒 `TableEnvironment` itu seperti **SQL client yang kamu pegang dari dalam Java**. Kamu tetap
> mengetik SQL yang sama, hanya saja SQL-nya disimpan di dalam program.

📝 10.2 (kenapa Step 3 memakai `StreamTableEnvironment.create(env)`)

```java
""" ... 'url' = '%s' ... """.formatted(cfg.jdbcUrl, ...)
```
> 🧒 `%s` itu **bagian kosong** di formulir. `.formatted(...)` mengisi bagian kosong itu secara
> berurutan dengan nilai sebenarnya.

**Yang perlu diperhatikan:** `hasil_transaksi` terus berubah karena `GROUP BY` di streaming tidak
pernah selesai. Setiap transaksi baru mengirim `-U`/`+U` (lihat 2.3), lalu sink melakukan upsert.

### Step 3 — `CdcToOdsSqlJob.java`: Kafka ➜ ODS dengan SQL

**a) Membaca JSON bersarang dengan `ROW<...>`**
```sql
`before` ROW<account_no STRING, balance STRING, ...>,
`after`  ROW<account_no STRING, balance STRING, ...>,
`source` ROW<lsn BIGINT>,
`op`     STRING
```
> 🧒 Pesan Debezium itu seperti **kotak di dalam kotak**: ada kotak `before` (foto sebelum), kotak
> `after` (foto sesudah), dan kotak `source` (keterangan asal). Tanda **titik** artinya **membuka
> kotak**: `after.balance` = buka kotak `after`, ambil `balance`.

📝 10.10 (`CREATE TABLE` di Flink hanya "alamat", tidak menyimpan data), 📝 10.11 (field JSON yang
tidak ditulis akan diabaikan; kolom `METADATA` untuk partition/offset), 📝 10.12 (dari mana Flink tahu
nama topic-nya)

**b) `COALESCE(after.x, before.x)`**
```sql
COALESCE(`after`.account_no, `before`.account_no) AS account_no
```
> 🧒 "Lihat **foto sesudah**. Kalau fotonya **tidak ada**, lihat **foto sebelum**." Pada DELETE,
> foto sesudah memang kosong (barisnya sudah hilang), jadi datanya diambil dari foto sebelum.

**c) `CASE op WHEN 'c' THEN 'INSERT' ...`**
> 🧒 **Kamus kecil** untuk menerjemahkan kode singkat Debezium (`r`, `c`, `u`, `d`) menjadi kata
> yang mudah dibaca manusia.

**d) `CAST(... AS DECIMAL(18,2))` dan `TO_TIMESTAMP_LTZ(..., 3)`**
> 🧒 Saldo datang sebagai **tulisan** ("1500000.00"). `CAST` itu seperti **menukar tulisan angka
> di kertas menjadi uang sungguhan** yang bisa dihitung.
>
> Waktu transaksi datang sebagai **angka besar** (milidetik sejak 1 Januari 1970).
> `TO_TIMESTAMP_LTZ(angka, 3)` mengubahnya kembali menjadi tanggal dan jam yang bisa dibaca.
> Angka `3` artinya "satuan angkanya milidetik".

**e) Soft delete**
```sql
cdc_op = 'DELETE' AS is_deleted
```
> 🧒 Saat rekening dihapus di core banking, kita tidak **merobek halaman buku**. Kita cukup
> **mencoret** namanya dan memberi tanda "sudah ditutup". Jejaknya tetap ada untuk audit.

**f) Sink dengan `PRIMARY KEY`** ➜ otomatis upsert (lihat 2.4). Perintah upsert-nya **dibuat oleh
connector**, jadi kita tidak bisa menambahkan `WHERE` seperti di Step 4. 📝 10.17

**g) `env.enableCheckpointing(10_000)`** ➜ save game setiap 10 detik (lihat 2.7).

**h) Top-N: pengaman pesan basi (hasil tugas minggu 4)**
```sql
CREATE TEMPORARY VIEW sibs_account_latest AS
SELECT ..., ROW_NUMBER() OVER (PARTITION BY account_no ORDER BY cdc_seq DESC) AS rn
FROM sibs_account_changes;

INSERT INTO ods_account SELECT ... FROM sibs_account_latest WHERE rn = 1;
```
> 🧒 Seperti **papan skor tertinggi** di mesin game. Untuk setiap rekening, Flink mengingat satu
> "juara" (`cdc_seq` terbesar). Pesan baru hanya diteruskan ke ODS kalau mengalahkan juaranya.

**Teknis:** Flink mengenali pola ini dan membuat operator **Rank** (terlihat di Flink UI). Operator ini
menyimpan baris juara setiap `account_no` di **state**, sehingga ukurannya ikut bertambah sesuai jumlah
rekening. 📝 10.17, 📝 10.18 (kesalahan umum saat menulisnya)

### Step 4 — `CdcToOdsDataStreamJob.java`: pipeline yang sama dengan Java murni

**a) `KafkaSource`**
```java
KafkaSource.<String>builder()
    .setBootstrapServers(...).setTopics(...).setGroupId(...)
    .setStartingOffsets(OffsetsInitializer.earliest())
    .setValueOnlyDeserializer(new TombstoneSafeStringSchema())
    .build();
```
> 🧒 *Builder* itu seperti **memesan burger**: "roti ini, daging ini, saus ini", lalu `build()` =
> "oke, buatkan". `earliest()` = baca dari **halaman pertama**, bukan dari halaman terakhir.
> `group.id` = **nama pembaca**: Kafka mencatat sampai halaman berapa pembaca ini sudah membaca.

`TombstoneSafeStringSchema` mengubah **bytes** isi pesan menjadi **String** (teks JSON mentah). Key
pesan diabaikan (*ValueOnly*). Membaca JSON-nya dilakukan belakangan oleh parser. Bedanya dengan
`SimpleStringSchema` bawaan Flink: pesan yang value-nya kosong (tombstone) **dilewati**, bukan
membuat job crash. 📝 10.9

**b) `DebeziumJsonParser`, kenapa `flatMap` dan bukan `map`?**
> 🧒 `map` itu **mesin jus**: 1 jeruk masuk, **pasti** 1 gelas keluar. `flatMap` itu **mesin jus
> yang bisa menolak jeruk busuk**: 1 jeruk masuk, bisa keluar **0** gelas (jeruknya dibuang) atau
> 1 gelas. Pesan JSON yang rusak = jeruk busuk.

```java
private transient ObjectMapper mapper;
public void open(OpenContext ctx) { mapper = new ObjectMapper(); }
```
> 🧒 Setiap koki di dapurnya masing-masing **membuat pisaunya sendiri** saat mulai bekerja
> (`open`), daripada pisaunya **dikirim lewat pos** dari kantor pusat (`transient` = jangan
> dikirim).

**Teknis:** Flink mengirim objek fungsi ke worker lewat jaringan (*serialization*). Objek yang
berat atau tidak bisa dikirim dibuat ulang di `open()`, yang dipanggil sekali per worker. 📝 10.7

**c) `keyBy(c -> c.accountNo)`** ➜ tukang pos yang sama untuk rekening yang sama (lihat 2.9).

**d) Upsert dengan pengaman pesan basi**
```sql
INSERT INTO ods_account_ds (...) VALUES (?, ?, ...)
ON CONFLICT (account_no) DO UPDATE SET
    balance = COALESCE(EXCLUDED.balance, ods_account_ds.balance), ...
WHERE ods_account_ds.cdc_seq IS NULL OR ods_account_ds.cdc_seq < EXCLUDED.cdc_seq
```
> 🧒 `?` = **kotak kosong** yang nanti diisi satu per satu oleh `ps.setString(1, ...)`,
> `ps.setString(2, ...)`, dan seterusnya.
>
> `COALESCE(baru, lama)` = **"pakai yang baru, kalau yang baru kosong, pakai yang lama."**
>
> `WHERE cdc_seq lama < cdc_seq baru` = **cek tanggal suratnya dulu** (lihat 2.13). Hanya
> perbarui kalau surat ini memang lebih baru.

Pengecekan ini dilakukan oleh **Postgres**, di baris yang memang sedang dibuka untuk upsert. Flink
tidak perlu mengingat apa pun. 📝 10.8 (`?` dan SQL injection), 📝 10.16, 📝 10.17

**e) Pengiriman per batch**
```java
.withBatchSize(500).withBatchIntervalMs(1000)
```
> 🧒 Tukang pos tidak bolak-balik untuk setiap surat. Dia berangkat kalau **tasnya sudah berisi 500
> surat** atau **sudah lewat 1 detik**, mana yang lebih dulu. Hemat perjalanan ke database.

📝 10.6 (isi `JdbcSink.sink(...)` dan `addSink(...)`)

---

## Bagian 5 — Rencana belajar 8 minggu

| Minggu | Topik | Praktik di repo ini | Selesai jika… |
|---|---|---|---|
| **1** | Java dasar (Bagian 3) + setup | Install IntelliJ + JDK 17. Baca dan jalankan **Step 1** | Bisa build jar, submit, dan melihat output di log |
| **2** | Flink SQL dari Java, changelog, upsert | **Step 2**. Ubah: tambah `COUNT(*)`, ganti `rows-per-second` | Paham kenapa `hasil_transaksi` terus ter-update |
| **3** | Kafka + CDC: topic, partisi, key, offset, consumer group, Debezium (2.14) | Nyalakan Debezium (6.5), ubah data di `sibs-db`, lihat pesannya di Kafka UI (localhost:8080) | Bisa menjelaskan isi `before`/`after`/`op` dan kenapa key = `account_no` |
| **4** | CDC ➜ ODS dengan SQL | **Step 3**. Tambah kolom di `sibs-db`, tambah tabel kedua (mis. `customers`), kerjakan tugas pesan basi (6.7) | INSERT/UPDATE/DELETE di `sibs-db` tercermin benar di `ods_account` |
| **5** | DataStream API | **Step 4**. Bandingkan dengan Step 3 | Paham `map/flatMap/keyBy/sink` dan upsert idempoten |
| **6** | State & waktu | Latihan: jumlah dan total transaksi per rekening per 1 menit (window); tandai jika > 10 transaksi/menit | Paham watermark dan window |
| **7** | Keandalan | Checkpoint & savepoint, restart strategy, pesan rusak ke topic DLQ (*side output*), membaca Flink UI (backpressure, lag) | Job bisa di-stop dengan savepoint lalu dilanjutkan tanpa kehilangan data |
| **8** | Menuju production | Flink Kubernetes Operator di GKE, koneksi AlloyDB (private IP, pooling), secret, CI/CD, unit test dengan `MiniCluster` | Paham jalur dari laptop sampai GKE |

**Metode belajar per step:** (1) baca bedah kode di Bagian 4, (2) jalankan, (3) **rusak dengan
sengaja** (hapus kolom, kirim JSON salah) lalu baca error-nya, (4) perbaiki, (5) kerjakan
challenge minggu itu di **Bagian 11** (kolom "Minggu" di tabelnya).

---

## Bagian 6 — Cara menjalankan di laptop

> Semua perintah untuk **PowerShell**, dijalankan dari folder `kafka-flink`.
> Java/Maven tidak perlu di-install: build dilakukan di dalam container Maven.

### 6.1 Nyalakan semua service
```powershell
# Pastikan Docker Desktop sudah jalan
docker compose up -d --build
```
| Service | Alamat | Login |
|---|---|---|
| Flink UI | http://localhost:8081 | |
| Kafka UI (termasuk menu *Kafka Connect*) | http://localhost:8080 | |
| Kafka Connect REST API (Debezium) | http://localhost:8083 | |
| `sibs-db`: database **sumber** | `localhost:5433` | `sibs` / `sibs123`, db `sibs` |
| `postgres-db`: database **ODS** | `localhost:5432` | `admin` / `password123`, db `flink_db` |

> Kedua database bisa dibuka dengan DBeaver/pgAdmin memakai alamat di atas. Sambungan ke `sibs-db`
> sebaiknya diset **Read-only** supaya data sumber tidak tertimpa tanpa sengaja. 📝 10.21

> Kafka juga bisa dibuka dari laptop (misalnya extension VS Code *Tools for Apache Kafka*) di
> **`localhost:9092`**. Alamat `kafka:29092` hanya untuk container lain di dalam Docker. 📝 10.21

> Tabel ODS dibuat otomatis oleh `scripts/postgres/01-init-ods.sql`, **hanya saat container
> postgres pertama kali dibuat**. Kalau tabel `ods_account` belum ada, jalankan manual
> (aman, hanya membuat tabel yang belum ada):
> `docker exec postgres-db psql -U admin -d flink_db -f /docker-entrypoint-initdb.d/01-init-ods.sql`

> **Slot Flink terbatas:** TaskManager punya 2 slot. Job streaming (Step 2, 3, 4) berjalan terus
> dan masing-masing memakai 1 slot. Jika job baru macet di status `CREATED`/`SCHEDULED`,
> cancel job lama dulu (lihat 6.8).

### 6.2 Build jar Java
```powershell
docker run --rm -v "${PWD}\flink-java:/app" -v "$env:USERPROFILE\.m2:/root/.m2" -w /app maven:3.9-eclipse-temurin-17 mvn -q package
# hasil: flink-java\target\ods-flink-jobs-1.0.jar  (otomatis terlihat di container sebagai /opt/flink/jobs/)
```
> Jangan pakai `mvn clean package`. `clean` menghapus folder `target`, sehingga sambungan folder ke
> container Flink putus (`/opt/flink/jobs` jadi kosong). Kalau terlanjur:
> `docker restart flink-jobmanager`.

> `mvn` **tidak** terpasang di laptop, jadi `mvn package` langsung di PowerShell akan error
> `'mvn' is not recognized`. Selalu pakai perintah `docker run ... maven ...` di atas.

**Setiap kali file `.java` diubah:**
1. Build ulang (perintah di atas). Kalau berhasil, tidak ada tulisan apa pun (`-q`).
2. Cancel job lama (6.8). Job yang sedang jalan **tidak** otomatis memakai jar baru.
3. Jalankan lagi dengan `flink run`.

Error **Java** (misalnya `';' expected`) muncul saat build. Error di dalam **teks SQL** baru muncul
saat `flink run`. 📝 10.19

### 6.3 Step 1 — Hello Stream
```powershell
docker exec flink-jobmanager flink run -c com.bank.ods.step1_hello.HelloStream /opt/flink/jobs/ods-flink-jobs-1.0.jar
docker logs flink-taskmanager --tail 20
```

### 6.4 Step 2 — SQL di dalam Java
```powershell
docker exec flink-jobmanager flink run -d -c com.bank.ods.step2_sql_in_java.SqlInJava /opt/flink/jobs/ods-flink-jobs-1.0.jar
docker exec -it postgres-db psql -U admin -d flink_db -c "SELECT * FROM hasil_transaksi LIMIT 10;"
```
Setelah selesai, cancel job ini (6.8) supaya slot tersedia untuk Step 3 dan 4.

### 6.5 Nyalakan Debezium (CDC dari `sibs-db` ke Kafka)

`sibs-db` sudah berisi tabel `accounts` dengan 3 rekening (1001, 1002, 1003). Daftarkan connector
Debezium **sekali saja** (setelah itu tersimpan, tetap jalan walau container di-restart):

```powershell
Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/sibs-accounts-connector/config -ContentType "application/json" -InFile scripts\debezium\sibs-accounts-connector.json
# mengirim isi file JSON ke Kafka Connect, sehingga Debezium tahu database & tabel mana yang dipantau
# dan ke topic mana pesannya dikirim. Flink TIDAK membaca file ini. (📝 10.12)

# cek connector apa saja yang terdaftar
Invoke-RestMethod http://localhost:8083/connectors

# cek status: harus "RUNNING"
Invoke-RestMethod http://localhost:8083/connectors/sibs-accounts-connector/status | ConvertTo-Json -Depth 5
```

Debezium langsung mengirim **snapshot** (3 rekening yang sudah ada, `op = "r"`) ke topic
`sibs.public.accounts`. Topic dibuat otomatis dengan 3 partisi, **asalkan** belum ada yang menulis ke
topic itu sebelumnya. Kalau kamu sempat mengirim pesan manual lebih dulu, Kafka membuat topic dengan
1 partisi (tetap berfungsi, hanya beda dari panduan).

Lihat pesannya di Kafka UI ➜ Topics ➜ `sibs.public.accounts` ➜ Messages (pilih **Seek type: Oldest**
supaya pesan lama ikut tampil), atau:

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic sibs.public.accounts --from-beginning --timeout-ms 5000
```

> Konfigurasi connector ada di `scripts/debezium/sibs-accounts-connector.json`. Yang penting:
> `decimal.handling.mode = string` (saldo dikirim sebagai teks supaya tidak ada pembulatan) dan
> `time.precision.mode = connect` (waktu dikirim sebagai milidetik).

### 6.6 Step 3 (SQL) dan Step 4 (DataStream)

**1. Jalankan kedua job:**
```powershell
docker exec flink-jobmanager flink run -d -c com.bank.ods.step3_cdc_sql.CdcToOdsSqlJob /opt/flink/jobs/ods-flink-jobs-1.0.jar
docker exec flink-jobmanager flink run -d -c com.bank.ods.step4_cdc_datastream.CdcToOdsDataStreamJob /opt/flink/jobs/ods-flink-jobs-1.0.jar
```

Job streaming tidak perlu "di-trigger" per data. Setelah dijalankan, job menyala terus dan menunggu
pesan baru. Yang memicu data adalah **perubahan di `sibs-db`**. 📝 10.4 (menambahkan argumen seperti
`--kafka.topic`), 📝 10.10 (`CREATE TABLE` hanya dijalankan sekali)

**2. Lihat hasil snapshot di ODS** (3 rekening, `cdc_op = SNAPSHOT`):
```powershell
docker exec -it postgres-db psql -U admin -d flink_db -c "SELECT account_no, balance, status, is_deleted, cdc_op, last_txn_ts FROM ods_account ORDER BY 1;"
```

**3. Ubah data di database SUMBER**, seperti yang terjadi di core banking:
```powershell
docker exec sibs-db psql -U sibs -d sibs -c "UPDATE accounts SET balance=1250000, last_txn_ts='2026-11-28 09:05:00' WHERE account_no='1001';" -c "UPDATE accounts SET balance=750000, last_txn_ts='2026-11-28 09:06:00' WHERE account_no='1002';" -c "UPDATE accounts SET balance=2000000, last_txn_ts='2026-11-28 09:10:00' WHERE account_no='1001';" -c "UPDATE accounts SET balance=0, status='CLOSED', last_txn_ts='2026-11-28 09:15:00' WHERE account_no='1003';" -c "DELETE FROM accounts WHERE account_no='1003';" -c "INSERT INTO accounts VALUES ('1004','C0004','SAV',100000,'IDR','ACTIVE','2026-11-28 09:20:00');"
```

**4. Cek kedua tabel ODS** (beberapa detik kemudian):
```powershell
docker exec -it postgres-db psql -U admin -d flink_db -c "SELECT account_no, balance, status, is_deleted, cdc_op, last_txn_ts FROM ods_account ORDER BY 1;"
docker exec -it postgres-db psql -U admin -d flink_db -c "SELECT account_no, balance, status, is_deleted, cdc_op, last_txn_ts FROM ods_account_ds ORDER BY 1;"
```
Hasil yang diharapkan (sudah diuji, kedua tabel sama):

| account_no | balance | status | is_deleted | cdc_op | last_txn_ts |
|---|---|---|---|---|---|
| 1001 | 2000000.00 | ACTIVE | f | UPDATE | 2026-11-28 09:10:00 |
| 1002 | 750000.00 | ACTIVE | f | UPDATE | 2026-11-28 09:06:00 |
| 1003 | 0.00 | CLOSED | **t** | DELETE | 2026-11-28 09:15:00 |
| 1004 | 100000.00 | ACTIVE | f | INSERT | 2026-11-28 09:20:00 |

Rekening 1003 dihapus di sumber, tapi di ODS hanya **ditandai** `is_deleted = t` (soft delete).

### 6.7 Eksperimen

**Eksperimen 1 — streaming live.** Jalankan simulator transaksi (30 transaksi acak, jeda 1 detik):
```powershell
docker exec sibs-db psql -U sibs -d sibs -c "CALL simulate_transactions(30, 1);"
```
Selama berjalan, buka jendela PowerShell lain dan jalankan query ODS berulang kali: saldonya ikut
berubah dalam hitungan detik. Setelah selesai, bandingkan dengan sumber:
```powershell
docker exec sibs-db psql -U sibs -d sibs -c "SELECT account_no, balance FROM accounts ORDER BY 1;"
```
Simulator ini hanya mengubah tabel `accounts` di `sibs-db`, tanpa Flink. Debezium yang menangkap
perubahannya. 📝 10.20 (cara membaca rumus saldo acaknya)

**Eksperimen 2 — pesan basi (sudah diuji).** Kirim pesan palsu langsung ke Kafka: UPDATE rekening
1001 dengan saldo `1.00` dan `lsn = 1` (jauh lebih tua dari yang tersimpan):
```powershell
Get-Content scripts\sample-data\stale-message.txt | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic sibs.public.accounts --reader-property parse.key=true --reader-property "key.separator=|"
```

> Mengirim pesan ke Kafka **tidak** mengubah tabel ODS secara langsung. Pesan itu hanya ditambahkan
> ke topic. Job Flink yang membacanya lalu menulis ke ODS, jadi **job harus sedang jalan** supaya
> efeknya terlihat. 📝 10.15

| Tabel | Saldo 1001 | Kenapa |
|---|---|---|
| `ods_account` (Step 3 versi awal, tanpa Top-N) | **1.00 ❌** | Upsert biasa = pesan yang **datang** terakhir menang |
| `ods_account` (Step 3 dengan Top-N) | tetap benar ✅ | Operator Rank menolak `cdc_seq` yang lebih kecil dari juaranya |
| `ods_account_ds` (Step 4, DataStream) | tetap benar ✅ | Ada pengaman `WHERE cdc_seq lama < cdc_seq baru` |

Pesan palsu tidak bisa dihapus atau diedit dari Kafka. Untuk memperbaiki saldo yang terlanjur salah,
buat perubahan baru di sumber (UPDATE rekening 1001 atau jalankan simulator), sehingga muncul pesan
dengan `lsn` yang lebih besar.

**Tugas minggu 4 (✅ sudah dikerjakan, lihat Bagian 4, Step 3 bagian h):** perbaiki Step 3 supaya kebal pesan
basi. Petunjuk: Top-N di Flink SQL (`ROW_NUMBER() OVER (PARTITION BY account_no ORDER BY cdc_seq DESC)`
lalu `WHERE rn = 1`). Pikirkan juga berapa besar state yang harus diingat Flink untuk itu, lalu
diskusikan dengan tim. Pengaman di sisi database (cara Step 4) sering lebih murah. 📝 10.17, 📝 10.18

**Eksperimen 3 — tambah kolom.** `ALTER TABLE accounts ADD COLUMN branch_code VARCHAR(8);` di
`sibs-db`, lalu UPDATE beberapa baris. Lihat pesan Debezium di Kafka UI: kolom baru langsung
muncul. Job Flink tidak error, tapi kolom itu diabaikan sampai kamu menambahkannya di Step 3/4.

**Eksperimen 4 — pesan kosong (*poison pill*, sudah diuji).** Kirim pesan dengan value kosong ke
topic, misalnya lewat Kafka UI ➜ Produce Message dengan Value dikosongkan. Pesan seperti ini dulu
membuat Step 4 crash terus-menerus (status RESTARTING). Sekarang Step 4 memakai
`TombstoneSafeStringSchema` sehingga pesan itu dilewati. Step 3 sejak awal aman karena format `json`
bawaan Flink sudah melewati pesan kosong. 📝 10.9

### 6.8 Stop job
Flink UI ➜ Running Jobs ➜ pilih job ➜ **Cancel Job**. Atau:
`docker exec flink-jobmanager flink list` lalu `docker exec flink-jobmanager flink cancel <job-id>`.

### 6.9 Mulai ulang dari nol (reset data CDC)
Kalau data sudah berantakan dan ingin kembali ke kondisi awal:
```powershell
# 1. cancel semua job Flink (6.8), lalu:
docker compose rm -sf kafka-connect sibs-db
foreach ($t in "sibs.public.accounts","_connect_configs","_connect_offsets","_connect_statuses") { docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t }
docker exec postgres-db psql -U admin -d flink_db -c "TRUNCATE ods_account, ods_account_ds;"
docker compose up -d
# 2. tunggu ±20 detik, lalu daftarkan connector lagi (6.5)
```

> **Langkah 2 wajib.** Reset menghapus pendaftaran connector. Kalau lupa, job Flink tetap RUNNING
> tanpa error, tapi ODS kosong karena tidak ada pesan yang datang. Cek dengan
> `Invoke-RestMethod http://localhost:8083/connectors`: harus berisi `sibs-accounts-connector`.
> Daftarkan connector **sebelum** mengirim pesan manual apa pun ke topic (lihat catatan partisi di
> 6.5). 📝 10.21

### 6.10 Cek lag (pesan yang belum dibaca Flink)
```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ods-account-sql
```
Group Step 4: `ods-account-datastream`. Bisa juga dilihat di Kafka UI ➜ **Consumers**. 📝 10.14

---

## Bagian 7 — Struktur proyek

```
kafka-flink/
├── docker-compose.yml              Kafka, Flink, sibs-db, Debezium, Postgres ODS, Kafka UI
├── Dockerfile                      Image Flink 1.20 (Java 17) + connector Kafka & JDBC
├── LEARNING_PATH.md                dokumen ini
├── scripts/
│   ├── dummy-table/new-table.sql   SQL awalmu (Flink SQL Client)
│   ├── sibs/01-init-sibs.sql       database SUMBER: tabel accounts, data awal, simulator transaksi
│   ├── debezium/sibs-accounts-connector.json   konfigurasi connector Debezium
│   ├── postgres/01-init-ods.sql    DDL tabel ODS
│   └── sample-data/
│       ├── stale-message.txt       pesan "basi" untuk Eksperimen 2
│       └── qlik-format-reference.txt   perkiraan format pesan Qlik (referensi produksi)
└── flink-java/
    ├── pom.xml
    └── src/main/java/com/bank/ods/
        ├── common/JobConfig.java               alamat Kafka/DB (bisa ditimpa via --arg)  📝 10.3
        ├── step1_hello/HelloStream.java        bentuk dasar job Flink
        ├── step2_sql_in_java/SqlInJava.java    SQL kamu, dibungkus Java
        ├── step3_cdc_sql/CdcToOdsSqlJob.java   Kafka(Debezium) ➜ ODS, gaya SQL
        └── step4_cdc_datastream/               Kafka(Debezium) ➜ ODS, gaya DataStream
            ├── AccountChange.java              POJO = 1 baris
            ├── DebeziumJsonParser.java         JSON ➜ POJO
            ├── TombstoneSafeStringSchema.java  bytes ➜ String, melewati pesan kosong
            └── CdcToOdsDataStreamJob.java      pipeline + upsert idempoten
```

---

## Bagian 8 — Hal penting untuk data perbankan

1. **Uang = `DECIMAL`/`BigDecimal`**, tidak pernah `FLOAT`/`DOUBLE`.
2. **Key Kafka = primary key tabel sumber.** Konfirmasi ke tim Qlik bagaimana message key diatur.
3. **Duplikat pasti terjadi** (retry, restart). Sink harus idempoten.
4. **Urutan:** pakai nomor urut perubahan (`changeSequence` di Qlik, `source.lsn` di Debezium) agar
   data lama tidak menimpa data baru.
5. **Operasi `REFRESH`:** saat *full load*, Qlik bisa mengirim operasi ini. Perlakukan seperti INSERT.
6. **Zona waktu:** core banking biasanya memakai WIB (Asia/Jakarta). Sepakati satu standar.
7. **Data sensitif (PII):** NIK, nomor HP, nama ibu kandung perlu di-mask/dienkripsi sesuai
   kebijakan bank dan OJK sebelum masuk ODS.
8. **Delete:** soft delete (`is_deleted`) atau hard delete? Putuskan bersama tim/arsitek.
9. **Perubahan skema** (kolom baru di SIBS): siapkan prosedurnya. Avro + Schema Registry lebih
   aman daripada JSON mentah.
10. **Password:** di production ambil dari Secret Manager / Kubernetes Secret, bukan di kode.
11. **Pesan kosong (tombstone) dan pesan rusak:** satu pesan seperti ini tidak boleh membuat job
    berhenti. Lewati dan catat (idealnya kirim ke topic DLQ).
12. **Nama topic harus disepakati.** Flink dan Qlik tidak saling tahu; mereka hanya bertemu lewat
    nama topic. Salah nama = job jalan tanpa error, tapi ODS tidak pernah terisi.

### Pertanyaan untuk dibawa ke rapat tim
- Format pesan Qlik: JSON atau Avro? Pakai Schema Registry? Minta contoh pesan asli, karena
  parsing di Step 3/4 (saat ini untuk Debezium) harus disesuaikan dengan format itu.
- Message key Kafka diisi apa? Satu topic per tabel?
- Di diagram ada **Dataflow (Stream)** dan **Flink on GKE**. Mana yang dipakai untuk apa?
- Butuh exactly-once, atau cukup at-least-once + upsert idempoten?
- Target latency dan volume (pesan/detik saat jam sibuk, misalnya tanggal gajian)?
- Versi Flink di GKE: 1.20 (LTS) atau 2.x? Versi connector harus menyesuaikan.
- Berapa juta baris di tabel-tabel yang masuk ODS? Ini menentukan apakah Top-N (state Flink) masih
  wajar, atau pengaman sebaiknya di database. (📝 10.17)
- Apakah trigger di AlloyDB diizinkan DBA?
- Siapa yang membuat dan merawat CI/CD serta YAML deploy Flink: DE atau tim platform? (📝 10.23)

---

## Bagian 9 — Sumber belajar

- Dokumentasi resmi Flink 1.20: https://nightlies.apache.org/flink/flink-docs-release-1.20/
  - *Learn Flink* ➜ "Intro to the DataStream API"
  - *Table API & SQL* ➜ "Concepts & Common API", "Dynamic Tables" (paling relevan untuk orang SQL)
  - *Connectors* ➜ Kafka, JDBC
- Latihan resmi: https://github.com/apache/flink-training
- Kursus gratis Confluent Developer: "Apache Flink 101" dan "Flink SQL"
- Buku: *Stream Processing with Apache Flink* (Hueske & Kalavri), bab 1–7
- Java dasar: https://dev.java/learn, cukup bagian "Language Basics" dan "Lambda Expressions"

---

## Bagian 10 — Catatan tanya jawab

Kumpulan pertanyaan dari sesi belajar yang belum dibahas di bagian lain. Dirujuk dari teks di atas
dengan tanda 📝.

### 📝 10.1 Cara membaca satu baris Java

Pola umum: `Tipe nama = sesuatu.kerjakan(bahan);`. Baca **dari kanan ke kiri**: kerjakan bagian
kanan, lalu simpan hasilnya ke variabel `nama` yang jenisnya `Tipe`.

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
// "Ambil mesin streaming yang aktif, beri nama env."
env.enableCheckpointing(10_000);
// Tanpa "Tipe nama =": tidak membuat barang baru, hanya MENYURUH env. "_" di 10_000 = pemisah ribuan.
```

> 🧒 Seperti mengisi toples: kue dibuat dulu (bagian kanan), lalu dimasukkan ke toples berlabel
> `env` (bagian kiri). `Tipe` = jenis toplesnya.

### 📝 10.2 `TableEnvironment.create(...)` vs `StreamTableEnvironment.create(env)`

| | Step 2 | Step 3 |
|---|---|---|
| Kode | `TableEnvironment.create(EnvironmentSettings.inStreamingMode())` | `StreamTableEnvironment.create(env)` |
| Artinya | SQL client mode streaming, berdiri sendiri | SQL client yang **menempel** pada mesin `env` |
| Kapan dipakai | Job yang hanya SQL tanpa pengaturan khusus | Butuh pengaturan dari `env` (misalnya checkpoint), atau ingin mencampur SQL dengan DataStream |

`inStreamingMode()` = query berjalan terus. `inBatchMode()` = query selesai setelah semua data dibaca.
Di Flink SQL Client, semua ini sudah disiapkan otomatis.

### 📝 10.3 `JobConfig.get(...)`: `private`, parameter, dan `defaultValue`

- `public` = boleh dipakai class lain. `private` = hanya kode di dalam `{ }` class itu sendiri.
  `JobConfig.get(...)` dari `CdcToOdsSqlJob` akan error saat build. Class lain cukup memakai
  `JobConfig.fromArgs(args)` lalu `cfg.kafkaTopic`.
- `get(String[] args, String name, String defaultValue)` hanya menyiapkan **3 wadah**. Wadah itu
  diisi oleh pemanggil, **sesuai urutan posisi**. Sama seperti stored procedure:
  `CALL simulate_transactions(30, 1)` mengisi `jumlah = 30`, `jeda_detik = 1`.
- Konstruktor memanggil `get` **5 kali**, sekali per pengaturan, dengan `name` dan `defaultValue` yang
  berbeda-beda.
- Perulangan mencari kata yang sama persis dengan `"--" + name`. Kalau ketemu, ambil kata
  sesudahnya (`args[i + 1]`). Kalau tidak ketemu, pakai `defaultValue`. Padanan SQL:
  `COALESCE((SELECT nilai FROM args WHERE nama = '--kafka.topic'), 'sibs.public.accounts')`.
- `i < args.length - 1`: kata terakhir tidak diperiksa, karena tidak ada kata sesudahnya untuk
  diambil sebagai nilai (mencegah crash).
- `.equals` mencocokkan huruf per huruf, termasuk besar/kecil. **Salah ketik** (`--kafka-topic`,
  `--Kafka.topic`) tidak memunculkan error. Diam-diam nilai default yang dipakai.
- Letak method di dalam file tidak berpengaruh. Java membaca seluruh class dulu saat build, jadi
  `get` boleh ditulis di bawah konstruktor. (Berbeda dengan script SQL yang dibaca dari atas.)

### 📝 10.4 Dari perintah `flink run` sampai `args`

```
docker exec flink-jobmanager  flink run -d -c <class> <file.jar>  --kafka.topic sibs.public.customers
└── milik Docker ───────────┘ └─── milik Flink CLI ────────────┘ └──── jadi args di main() ────────┘
```

Setiap program mengambil bagiannya sendiri dan meneruskan sisanya. **Nama jar adalah garis batas**:
opsi Flink ditulis sebelum jar, argumen programmu sesudahnya. Kalau `--kafka.topic` ditulis sebelum
jar, Flink CLI menolaknya (`Unrecognized option`).

`JobConfig.fromArgs(args)` **selalu** dijalankan. Tanpa argumen, `args` kosong dan semua pengaturan
memakai default. Argumen juga bisa diisi lewat Flink UI (kolom *Program Arguments*) atau, di
production, lewat bagian `args:` di YAML `FlinkDeployment`. Kodenya tidak perlu diubah.

### 📝 10.5 `main`, `String[] args`, dan `DataStream<String>`

`public static void main(String[] args)` = pintu masuk program. `public` (Flink di luar class),
`static` (belum ada object saat program mulai), `void` (tidak mengembalikan nilai), `main` (nama
wajib), `args` (kata-kata setelah nama jar).

| | `String[] args` | `DataStream<String>` |
|---|---|---|
| Bentuk | Daftar dengan jumlah tetap | Aliran yang tidak pernah selesai |
| Kapan tersedia | Semuanya sekaligus, saat start | Satu per satu, setiap ada pesan baru |
| Akses `x[0]`? | ✅ | ❌, hanya bisa dipasangi `.flatMap`, `.keyBy`, `.addSink` |

> 🧒 `String[]` = sekotak krayon (jumlahnya pasti). `DataStream` = air keran yang terus mengalir.

`[]` = array (daftar). `<...>` = generic (wadah ini berisi apa).

### 📝 10.6 Lambda `(ps, c) -> {...}` dan `JdbcSink`

`ps` dan `c` **tidak kita buat**. Lambda itu adalah **instruksi titipan**: JdbcSink yang membuat `ps`
(PreparedStatement dari `UPSERT_SQL`), mengambil `c` dari aliran, lalu memanggil lambda kita untuk
setiap baris. Nama `ps`/`c` bebas.

Bentuk lengkap lambda itu adalah class yang memenuhi interface `JdbcStatementBuilder<AccountChange>`:

```java
public class AccountChangeStatementBuilder implements JdbcStatementBuilder<AccountChange> {
    @Override
    public void accept(PreparedStatement ps, AccountChange c) throws SQLException {
        ps.setString(1, c.accountNo);   // ... dst
    }
}
```

Karena interface itu hanya punya satu method, Java mengizinkan bentuk pendek `(ps, c) -> { ... }`.

`keyed.addSink(JdbcSink.sink(...))` adalah dua langkah: `JdbcSink.sink(SQL, pengisi ?, aturan batch,
koneksi)` **merakit** sink, lalu `addSink` **memasangnya** di ujung aliran. Keduanya belum
menulis apa pun. Setelah `env.execute(...)`, sink di TaskManager menjalankan: `open()` (buka
koneksi) ➜ untuk setiap baris: panggil lambda, masukkan ke batch, kirim per 500 baris/1 detik ➜
`close()`.

Di Flink 1.20, `addSink`/`SinkFunction` sudah *deprecated*. Penggantinya `sinkTo(...)` dengan
`JdbcSink.builder()`, yang baru tersedia di `flink-connector-jdbc` 3.3+.

### 📝 10.7 Pengiriman objek ke TaskManager dan `transient`

Pengirimannya **otomatis** oleh Flink. Tugas kita hanya menandai field yang tidak boleh ikut dikirim
dengan `transient`, lalu mengisinya di `open()`. Kalau lupa untuk objek yang tidak bisa dikirim
(misalnya koneksi database), job gagal saat submit dengan error `... is not serializable`.

### 📝 10.8 Kenapa `?` mencegah SQL injection

Dengan `?`, Postgres menerima SQL **dan** nilai secara **terpisah**: struktur perintah dibaca dan
dikunci dulu, lalu nilai dimasukkan sebagai **isi kolom**, tidak pernah dibaca sebagai SQL. Teks
`x'); DROP TABLE ods_account_ds; --` hanya akan tersimpan sebagai teks aneh di kolom.

Kalau SQL dibuat dengan **menyambung teks** (`"... VALUES ('" + c.cifNo + "')"`), tanda `'` di dalam
data bisa menutup string lebih awal, lalu sisanya dijalankan sebagai perintah.

> 🧒 `?` = formulir dengan kotak isian; apa pun yang ditulis di kotak "Nama" tetap dianggap nama.
> Menyambung teks = membacakan surat bebas di depan kelas; kalimat apa pun ikut terbaca.

### 📝 10.9 Pesan kosong (tombstone) dan *poison pill*

Kasus nyata: pesan dengan value `null` dikirim ke topic, lalu Step 4 crash dengan
`NullPointerException at SimpleStringSchema.deserialize`, restart, bertemu pesan yang sama, crash
lagi (status RESTARTING terus). Pesan yang membuat job mati berulang-ulang disebut **poison pill**.

Perbaikan: `TombstoneSafeStringSchema` mengembalikan `null` untuk pesan kosong, dan Flink otomatis
melewatinya. Pesan yang bukan JSON (misalnya `test`) tidak membuat crash, karena ditangkap
`try/catch` di parser lalu dicatat di log TaskManager (`Pesan JSON tidak valid, dilewati`).

Step 3 aman karena format `json` bawaan Flink sudah melewati pesan kosong, ditambah
`'json.ignore-parse-errors' = 'true'`.

### 📝 10.10 `CREATE TABLE` di Flink hanya "alamat"

- `CREATE TABLE` di Flink **tidak membuat tabel dan tidak menyimpan data**. Isinya hanya: bentuk
  kolom + data ada di mana (`'connector'`, `'topic'`/`'table-name'`, alamat). Definisinya hanya ada
  di memori job dan hilang saat job berhenti.
- Tabel sungguhan `ods_account` di Postgres dibuat oleh `scripts/postgres/01-init-ods.sql`. Kalau
  tabel itu tidak ada, Flink **tidak** membuatkannya; job error saat menulis.
- Nama setelah `CREATE TABLE` adalah nama di Flink; nama tabel sungguhan diambil dari `'table-name'`.
  `PRIMARY KEY ... NOT ENFORCED` = Flink tidak mengecek keunikan, hanya memakainya sebagai kunci upsert.
- Tidak ada setting yang menyatakan "ini source" atau "ini sink". Perannya ditentukan pemakaian:
  dipakai di `FROM` = source, dipakai di `INSERT INTO` = sink. Opsi berawalan `scan.*` (untuk
  membaca) dan `sink.*` (untuk menulis) hanya petunjuk.
- `main()` dijalankan **sekali**: `CREATE TABLE`/`CREATE VIEW` didaftarkan, lalu `INSERT INTO`
  mengirim job. Yang berjalan terus adalah aliran datanya, bukan `CREATE TABLE`.
- `CREATE TEMPORARY VIEW` hanya menyimpan teks query, sama seperti `CREATE VIEW` di Postgres.

### 📝 10.11 Mencocokkan JSON dengan kolom `CREATE TABLE`

- Kolom dicocokkan berdasarkan **nama yang sama persis** dengan field JSON. Field yang tidak ditulis
  (misalnya `ts_ms`, `transaction`, atau `source.table`) **diabaikan**, tidak error.
- Bagian `source` diisi Debezium dengan keterangan asal perubahan: `db`, `schema`, `table`, `lsn`
  (nomor urut di log database), `txId`, `ts_ms`, `snapshot`. Kita hanya mengambil `lsn`. Kalau butuh
  yang lain: `` `source` ROW<lsn BIGINT, `table` STRING, ts_ms BIGINT> ``.
- `before`, `after`, `source`, `op` dibungkus backtick karena termasuk kata khusus di Flink SQL.
- Partition, offset, dan timestamp pesan Kafka tidak ada di JSON. Kalau ingin ikut dibaca, tambahkan
  kolom metadata:
  ```sql
  kafka_partition INT    METADATA FROM 'partition' VIRTUAL,
  kafka_offset    BIGINT METADATA FROM 'offset'    VIRTUAL
  ```

### 📝 10.12 Dari mana Flink tahu nama topic-nya?

- Dari `JobConfig`: default `"sibs.public.accounts"` yang **diketik manual**, atau dari argumen
  `--kafka.topic`. `JobConfig` **tidak** membaca file JSON Debezium.
- Debezium membuat nama topic dari config-nya: `topic.prefix` (`sibs`) + schema (`public`) + tabel
  (`accounts`). Tabel yang dipantau ditentukan `table.include.list`.
- File JSON Debezium sampai ke Kafka Connect karena **kamu kirim** lewat `Invoke-RestMethod ...
  -InFile` (6.5), bukan lewat mount. Kafka Connect menyimpannya di topic internal `_connect_configs`.
- Debezium dan Flink **tidak pernah bicara langsung**. Mereka hanya bertemu lewat nama topic yang
  disamakan. Kalau berbeda, job tetap jalan tanpa error, tapi tidak membaca apa-apa.
- **Banyak tabel:** tambahkan ke `table.include.list` (`public.accounts,public.customers`). Debezium
  membuat satu topic per tabel. Di Flink, buat satu `CREATE TABLE` per topic (kolomnya berbeda).
  Untuk belajar, satu job per tabel lebih mudah dirawat.

### 📝 10.13 Partition, offset, dan key

- **Partition** = laci. **Offset** = nomor urut pesan **di dalam laci itu**, mulai dari 0, dihitung
  per partition. Jadi "partition 0 offset 2" dan "partition 1 offset 2" adalah pesan yang berbeda.
- Satu key selalu masuk partition yang sama (kira-kira `hash(key) % jumlah_partition`). Satu
  partition berisi **banyak** key. Urutan dijamin per key, bukan untuk seluruh topic.
- Di Kafka UI ➜ Topics ➜ topic ➜ **Messages**: pilih *Seek type: Oldest*, lalu klik satu pesan untuk
  melihat Key dan Value.

### 📝 10.14 Melihat lag

**Lag** = pesan yang belum dibaca = offset terakhir di topic − offset yang sudah dibaca.

| Cara | Keterangan |
|---|---|
| Kafka UI ➜ Consumers ➜ `ods-account-sql` / `ods-account-datastream` | Paling mudah |
| `kafka-consumer-groups.sh --describe --group ...` (6.10) | Kolom `CONSUMER-ID` berisi `-` itu normal untuk Flink |
| Flink UI ➜ job ➜ kotak source ➜ Metrics ➜ `pendingRecords` | Paling akurat, real time |

Flink melaporkan posisi bacanya ke Kafka **hanya saat checkpoint** (setiap 10 detik), jadi angka di
Kafka bisa terlambat sampai 10 detik. Saat recovery, Flink memakai posisi di checkpoint-nya sendiri,
bukan angka di Kafka. Job baru (tanpa checkpoint) dengan `earliest` selalu membaca dari awal topic.

### 📝 10.15 Mengirim pesan palsu ≠ mengubah tabel ODS

Pesan palsu hanya **ditambahkan** ke topic. Kedua job (group id berbeda) membaca pesan yang sama,
lalu masing-masing menulis ke ODS dengan caranya sendiri. Kalau tidak ada job yang jalan, pesannya
menunggu di Kafka (terlihat sebagai lag), dan ODS tidak berubah sampai job dinyalakan.

Pesan di Kafka **tidak bisa diedit atau dihapus**. Kesalahan diperbaiki dengan pesan baru yang lebih
baru (`lsn` lebih besar), yaitu dengan membuat perubahan di sumber.

### 📝 10.16 Kenapa Kafka tidak bisa dipakai untuk mengecek pesan basi?

1. Kafka hanya tahu **urutan pesan datang**, bukan isinya. Pesan palsu yang datang terakhir dianggap
   "paling baru".
2. Kafka tidak bisa ditanya "seq terakhir rekening 1001 berapa?". Tidak ada `WHERE`; harus membaca
   seluruh topic.

Jadi tetap butuh catatan "seq terakhir per rekening" yang bisa dicari cepat: **state Flink** (Step 3
Top-N) atau **tabel ODS** (Step 4).

> 🧒 Kafka = tumpukan surat sesuai urutan datang. Tabel ODS = buku besar yang diurutkan per nama.

### 📝 10.17 Top-N vs pengaman di database

**Siapa mengecek apa** (pesan A seq 100, B seq 200, C palsu seq 1):

| | Step 3 (Top-N) | Step 4 |
|---|---|---|
| Yang mengecek | Flink (operator Rank) | Postgres (`WHERE` di upsert) |
| Pembanding | Juara yang **diingat Flink** | Kolom `cdc_seq` di **tabel ODS** |
| Pesan C sampai ke Postgres? | Tidak, dibuang di Flink | Ya, tapi update dibatalkan |
| Data "seq terakhir" disimpan | 2 kali (state Flink + tabel ODS) | 1 kali (tabel ODS) |

**Kode Step 3 yang memakai state:** hanya `ROW_NUMBER() OVER (PARTITION BY account_no ...)` +
`WHERE rn = 1` (operator **Rank**). View `sibs_account_changes` (`COALESCE`, `CAST`, `CASE`) tidak
menyimpan apa pun. Aturan umumnya: operator butuh state kalau harus membandingkan dengan data
sebelumnya (`ROW_NUMBER`, `GROUP BY`, join dua aliran).

**Ukurannya:** ± 200 byte per rekening. 3 rekening ± 10 KB (ukuran checkpoint di laptop); 10 juta
rekening ± 2 GB, terus bertambah, ikut di setiap checkpoint, dan memperlambat recovery.

**Yang lebih murah dari cara Step 4 adalah penyimpanannya, bukan compute-nya.** Keduanya hanya
melakukan satu perbandingan angka per pesan. Tapi ini **bukan** alasan untuk memindahkan semua proses
ke database: AlloyDB dipakai bersama oleh aplikasi lain, sedangkan Flink lebih mudah diperbesar.
Transformasi, join, dan agregasi tetap di Flink; database cukup untuk pengecekan ringan terhadap
baris yang memang sedang ditulis.

**Kenapa Step 3 tidak bisa langsung memakai `WHERE` seperti Step 4?** Perintah upsert Step 3 dibuat
oleh connector JDBC Flink dan tidak bisa ditambahi `WHERE`. Pilihan yang ada:

| Cara | Pengecekan di | Aman dari jeda batch? | Catatan |
|---|---|---|---|
| Top-N (sekarang) | Flink | ✅ | State besar di skala jutaan rekening |
| Trigger `BEFORE UPDATE` di `ods_account` | Postgres | ✅ | Murni SQL, tapi logikanya "tersembunyi" di DB; butuh izin DBA |
| SQL untuk transformasi + `JdbcSink` dengan `WHERE` (gabungan) | Postgres | ✅ | Titik tengah yang disarankan: logika tetap SQL, sink sedikit Java |
| Lookup join (`LEFT JOIN ods_account FOR SYSTEM_TIME AS OF proc_time`) | Flink mengintip DB | ❌ | 1 SELECT tambahan per pesan; bisa bocor karena sink menulis per batch |

Contoh trigger:
```sql
CREATE OR REPLACE FUNCTION tolak_pesan_basi() RETURNS trigger AS $$
BEGIN
    IF OLD.cdc_seq IS NOT NULL AND NEW.cdc_seq <= OLD.cdc_seq THEN
        RETURN NULL;   -- batalkan update baris ini, tanpa error
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_tolak_pesan_basi BEFORE UPDATE ON ods_account
FOR EACH ROW EXECUTE FUNCTION tolak_pesan_basi();
```

Kenapa `INSERT INTO ods_account oa ... WHERE cdc_seq < oa` tidak bisa: tabel tujuan `INSERT` tidak
bisa diberi alias dan tidak terlihat di `WHERE`; yang bisa dilihat `WHERE` hanya tabel di `FROM`.

### 📝 10.18 Kesalahan umum saat menulis Top-N

| Kesalahan | Seharusnya |
|---|---|
| `ROW_NUMBER() (PARTITION BY ...)` | `ROW_NUMBER() OVER (PARTITION BY ...)` |
| `PARTITION BY cdc_seq DESC` / `ORDER BY DESC` | `PARTITION BY account_no ORDER BY cdc_seq DESC` |
| `WHERE rn = 1` di `SELECT` yang sama dengan `ROW_NUMBER` | Filter di query luar (subquery atau view terpisah). `WHERE` dijalankan sebelum `SELECT`, jadi `rn` belum ada |
| Koma tertinggal sebelum `FROM` setelah menghapus kolom | Hapus komanya |

Flink streaming hanya mengenali Top-N dengan pola
`SELECT ... FROM (SELECT ..., ROW_NUMBER() OVER (...) AS rn FROM ...) WHERE rn = 1`. Menaruh
`ROW_NUMBER` di view lalu memfilter `rn = 1` di `INSERT` juga sah, karena view digabung ke query.

### 📝 10.19 Build ulang dan membaca error

- Flink menjalankan jar. Ubah `.java` ➜ build ulang ➜ cancel job lama ➜ `flink run` lagi.
  Tanpa cancel, job lama tetap memakai kode lama (dan memakan slot).
- Yang **tidak** perlu build ulang: argumen `--...` (cukup run ulang), data di `sibs-db`, config
  Debezium (kirim ulang PUT), `docker-compose.yml`, SQL di Flink SQL Client.
- Error **Java** muncul saat build, misalnya `CdcToOdsSqlJob.java:[133,13] ';' expected` = baris 133,
  kolom 13. Error di **teks SQL** baru muncul saat `flink run`, karena bagi Java SQL hanya teks.
- Error SQL menunjuk tempat parser **mulai bingung**, yang sering satu kata **sesudah** kesalahan
  sebenarnya. Contoh: `WHEREN rn = 1` dilaporkan sebagai `Encountered "rn"`, karena `WHEREN` dibaca
  sebagai alias tabel.

### 📝 10.20 Rumus saldo acak di simulator

```sql
GREATEST(0, balance + round((random() * 200000 - 100000)::numeric, -3))
```
Baca dari dalam ke luar: `random()` (0 sampai <1) ➜ `* 200000 - 100000` (−100.000 sampai
+100.000) ➜ `::numeric` (`round` dengan digit negatif butuh NUMERIC) ➜ `round(..., -3)` (bulatkan ke
ribuan) ➜ `balance + ...` (setor/tarik) ➜ `GREATEST(0, ...)` (saldo tidak boleh minus; sama dengan
`CASE WHEN x < 0 THEN 0 ELSE x END`). Hanya untuk simulasi; di core banking sungguhan transaksi yang
melebihi saldo ditolak.

### 📝 10.21 Lingkungan laptop: hal-hal yang pernah terjadi

- **Data sumber tertimpa lewat DBeaver.** Kembalikan dengan SQL biasa, atau reset (6.9). Mengubah
  primary key (`1001` ➜ `e`) dicatat Debezium sebagai DELETE baris lama + INSERT baris baru, sehingga
  di ODS muncul baris `e` dengan `is_deleted = true`. Set koneksi `sibs-db` di DBeaver ke Read-only.
- **Setelah reset, ODS kosong padahal job RUNNING.** Connector Debezium belum didaftarkan ulang.
- **Topic hanya 1 partition.** Ada pesan manual yang dikirim sebelum connector terdaftar, sehingga
  Kafka membuat topic dengan pengaturan default.
- **Semua container dibuat ulang** (misalnya setelah `docker compose down` atau reset Docker Desktop):
  karena tidak memakai volume, semua data hilang dan connector harus didaftarkan ulang.
- **VS Code Kafka extension:** *Add New Cluster* ➜ bootstrap `localhost:9092`, tanpa SASL/SSL. File
  `.kafka` bisa dipakai untuk mengirim/membaca pesan dengan sekali klik.

### 📝 10.22 Alur end-to-end

```
① SIBS: transaksi mengubah baris, dicatat di log database (WAL)
② Debezium (laptop) / Qlik (production): membaca log, membuat 1 pesan JSON per perubahan
③ Kafka: menyimpan pesan di topic, dibagi per partition berdasarkan key, berurutan per key
④ Flink: bytes ➜ String ➜ parse/rapikan (view atau parser) ➜ keyBy ➜ sink
⑤ ODS: upsert; rekening baru = INSERT, lebih baru = UPDATE, lebih lama = diabaikan,
   DELETE di sumber = is_deleted = true
```

Format pesan Qlik berbeda dari Debezium (`message.data`, `message.headers.operation`,
`changeSequence`). Saat pindah ke Qlik, yang diubah hanya langkah ④ bagian parsing.

### 📝 10.23 Scope Data Engineer (DE)

Berbeda di tiap perusahaan, jadi konfirmasi ke manajer. Pembagian yang umum:

| Scope DE | Biasanya tim lain |
|---|---|
| Kode job Flink (SQL/Java), `pom.xml` | Cluster Kafka (tim platform/streaming) |
| Desain tabel ODS (DE mengajukan DDL, DBA menjalankan) | Qlik/CDC (tim CDC atau tim sumber) |
| Logika data: upsert, soft delete, pesan basi, validasi | GKE, Flink Operator, checkpoint storage (tim platform) |
| Kesepakatan nama topic dan format pesan | AlloyDB instance, user, izin, trigger (DBA) |
| Menentukan apa yang dipantau (lag, job gagal) | Secret Manager (platform/security) |
| Sering: YAML `FlinkDeployment` (di-review platform) | CI/CD yang build jar dan deploy |

Folder `target`, `docker run maven ...`, dan `flink run` manual hanya untuk belajar dan tes di
laptop. Di production, jar dibuat otomatis oleh CI/CD setelah kode di-push ke Git.

---

## Bagian 11 — Challenge

Latihan untuk menguji pemahaman, semuanya memakai lingkungan laptop di repo ini. Soal tidak
disertai jawaban. **Petunjuk** disembunyikan (klik untuk membuka); coba dulu minimal 30 menit
sebelum membukanya.

**Aturan main**
- Kerjakan di package baru `com.bank.ods.challenge` (atau buat cabang Git). Step 1–4 tetap utuh
  sebagai pembanding.
- Tabel ODS baru: tambahkan DDL-nya ke `scripts/postgres/01-init-ods.sql` **dan** jalankan manual
  (file itu hanya otomatis dijalankan saat container pertama kali dibuat, lihat 6.1).
- Ingat batas **2 slot** (6.1). Cancel job yang tidak dipakai sebelum menjalankan job baru.
- "Lulus" berarti **semua** kriteria terpenuhi dan kamu bisa menjawab pertanyaan refleksinya tanpa
  melihat catatan.

Tingkat: ⭐ pemanasan · ⭐⭐ butuh berpikir · ⭐⭐⭐ setara pekerjaan nyata · 👑 proyek akhir

| # | Challenge | Tingkat | Minggu | Selesai |
|---|---|---|---|---|
| C1 | Detektif pesan Debezium | ⭐ | 3 | ☐ |
| C2 | Ikuti satu perubahan dari ujung ke ujung | ⭐ | 3–4 | ☐ |
| C3 | Kolom `branch_code` sampai ke ODS | ⭐ | 4 | ☐ |
| C4 | Jejak asal data (lineage) | ⭐⭐ | 4 | ☐ |
| C5 | Replay: apakah ODS-mu benar-benar idempoten? | ⭐⭐ | 5 | ☐ |
| C6 | Lag dan job yang tertinggal | ⭐⭐ | 5–7 | ☐ |
| C7 | Validasi data + DLQ dengan side output | ⭐⭐⭐ | 7 | ☐ |
| C8 | Mutasi per menit dan deteksi rekening "sibuk" (window) | ⭐⭐⭐ | 6 | ☐ |
| C9 | Stop dengan savepoint, lanjut tanpa kehilangan data | ⭐⭐ | 7 | ☐ |
| C10 | Replication slot yang menggendut | ⭐⭐ | 7 | ☐ |
| C11 | Tabel kedua + join: `ods_customer_account` | ⭐⭐⭐ | 4–6 | ☐ |
| C12 | Unit test parser tanpa Docker | ⭐⭐ | 8 | ☐ |
| C13 | Code review kode sendiri | ⭐⭐ | kapan saja | ☐ |
| C14 | 👑 Migrasi ke format Qlik | 👑 | 8 | ☐ |

---

### C1 — Detektif pesan Debezium ⭐

**Misi.** Tanpa membuka ODS, jawab pertanyaan berikut hanya dari pesan di topic
`sibs.public.accounts` (Kafka UI atau `kafka-console-consumer`):
1. Pesan mana yang berasal dari snapshot, dan berapa jumlahnya?
2. Untuk rekening 1001, urutkan semua perubahannya dan tulis saldo sebelum ➜ sesudah di tiap langkah.
3. Di partition mana rekening 1001, 1002, 1003, 1004 berada? Apakah dua rekening berbagi partition?
4. Pesan DELETE rekening 1003: kolom apa saja yang terisi di `before`? Apa yang terjadi kalau tabel
   sumber **tidak** memakai `REPLICA IDENTITY FULL`?

**Kriteria lulus.** Jawabanmu cocok dengan isi `ods_account` (cek setelah menjawab).

**Refleksi.** Kenapa urutan pesan 1001 dijamin, padahal urutan antar rekening tidak?

<details><summary>Petunjuk</summary>

- Kafka UI ➜ Messages: aktifkan kolom *Partition* dan *Offset*, filter Key berisi `1001`.
- Untuk no. 4: coba di tabel lain (`CREATE TABLE coba (id INT PRIMARY KEY, x TEXT)` tanpa
  `REPLICA IDENTITY FULL`, tambahkan ke `table.include.list`), lalu DELETE satu baris.
</details>

---

### C2 — Ikuti satu perubahan dari ujung ke ujung ⭐

**Misi.** Jalankan satu UPDATE untuk rekening 1002 di `sibs-db`, lalu catat bukti di **setiap**
titik alur 📝 10.22: WAL/LSN di sumber, pesan di Kafka (partition + offset), metrik di Flink UI
(*Records Received* bertambah), baris di `ods_account` dan `ods_account_ds`.

**Kriteria lulus.** Satu tabel berisi 5 baris (①–⑤), masing-masing dengan perintah/layar yang kamu
pakai dan nilai yang terlihat. Nilai `source.lsn` di Kafka harus sama dengan `cdc_seq` di ODS.

**Refleksi.** Kalau ODS tidak berubah, di titik mana kamu mulai mencari, dan kenapa dari situ?

<details><summary>Petunjuk</summary>

LSN saat ini di sumber: `SELECT pg_current_wal_lsn();`. Bentuknya `0/1A2B3C4` (heksadesimal),
sedangkan Debezium mengirim angka desimal. Konversi: `SELECT '0/1A2B3C4'::pg_lsn - '0/0'::pg_lsn;`.
</details>

---

### C3 — Kolom `branch_code` sampai ke ODS ⭐

**Misi.** Lanjutan Eksperimen 3 (6.7). Tambahkan `branch_code` di `sibs-db`, lalu buat kolom itu
terisi di **kedua** tabel ODS (Step 3 dan Step 4).

**Kriteria lulus.**
- UPDATE yang mengisi `branch_code` di sumber terlihat di `ods_account` dan `ods_account_ds`.
- Rekening yang belum punya `branch_code` tidak error (nilainya NULL).
- Kamu tahu file mana saja yang berubah, dan urutan deploy-nya (DB dulu atau job dulu?).

**Refleksi.** Di production, kolom baru di SIBS muncul tanpa pemberitahuan. Apa yang terjadi pada
job-mu sebelum kamu sempat mengubahnya? Apakah ada data yang hilang permanen?

<details><summary>Petunjuk</summary>

Yang berubah: `ALTER TABLE` di ODS, `ROW<...>` + view + sink di Step 3, POJO + parser + `UPSERT_SQL`
+ nomor `?` di Step 4. Untuk refleksi: pesan lama di Kafka **sudah berisi** kolom baru, jadi bisa
dibaca ulang. Pikirkan bagaimana caranya (C5).
</details>

---

### C4 — Jejak asal data (lineage) ⭐⭐

**Misi.** Auditor bertanya: "Baris ODS ini berasal dari pesan Kafka yang mana?" Tambahkan kolom
`kafka_partition`, `kafka_offset`, dan `source_ts` (waktu perubahan di sumber, dari `source.ts_ms`)
ke `ods_account`.

**Kriteria lulus.** Untuk satu baris di ODS, kamu bisa menemukan pesan aslinya di Kafka UI
hanya dari nilai partition + offset-nya.

**Refleksi.** Hitung selisih `ods_updated_at` (Step 4) atau waktu sekarang dengan `source_ts`. Itu
latency end-to-end. Berapa angkanya di laptop, dan komponen mana yang paling banyak menyumbang?

<details><summary>Petunjuk</summary>

Kolom `METADATA FROM 'partition'` / `'offset'` (📝 10.11). `ts_ms` ada di dalam `source`, jadi
`ROW<lsn BIGINT, ts_ms BIGINT>`. Perhatikan juga `sink.buffer-flush.interval` dan interval
checkpoint saat menghitung latency.
</details>

---

### C5 — Replay: apakah ODS-mu benar-benar idempoten? ⭐⭐

**Misi.** Simulasikan "job harus membaca ulang seluruh topic" (misalnya setelah bug diperbaiki):
1. Catat isi `ods_account` dan `ods_account_ds`.
2. Cancel kedua job, lalu jalankan lagi **tanpa** savepoint.
3. Selama replay berjalan, query ODS berulang kali dengan cepat.

**Kriteria lulus.**
- Isi akhir ODS sama persis dengan langkah 1 (buktikan dengan query, bukan dengan mata).
- Kamu bisa menjelaskan apakah selama replay **sempat** terlihat saldo lama di salah satu tabel, dan
  kenapa satu tabel berbeda dari yang lain.

**Refleksi.** Job baru memakai `group.id` yang sama dengan yang lama, tapi tetap membaca dari offset
0. Kenapa? Ubah Step 4 supaya job baru **melanjutkan** dari offset terakhir yang di-commit, dan
baru membaca dari awal kalau group itu belum pernah ada.

<details><summary>Petunjuk</summary>

- `OffsetsInitializer.earliest()` mengabaikan offset yang tersimpan di Kafka. Lihat
  `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`. Padanannya di SQL:
  `'scan.startup.mode' = 'group-offsets'` + `'properties.auto.offset.reset' = 'earliest'`.
- Untuk saldo lama: Step 3 memulai dengan state Rank yang kosong, jadi pesan pertama yang dibaca
  ulang menjadi "juara". Sink JDBC-nya tidak punya `WHERE`. Bandingkan dengan Step 4.
</details>

---

### C6 — Lag dan job yang tertinggal ⭐⭐

**Misi.** Buat lag dengan sengaja, lalu amati Flink mengejarnya.
1. Cancel job Step 4.
2. `CALL simulate_transactions(2000, 0);`
3. Ukur lag group `ods-account-datastream` (6.10).
4. Jalankan lagi Step 4 (versi C5 yang melanjutkan dari offset), amati lag turun ke 0.

**Kriteria lulus.** Grafik/tabel sederhana: lag vs waktu (ambil 5–10 titik), dan perkiraan
throughput job (pesan/detik).

**Refleksi.** Saat mengejar ketertinggalan, ODS menampilkan saldo yang "benar tapi terlambat".
Aplikasi mana di arsitektur Bagian 0 yang paling dirugikan oleh ini, dan metrik apa yang harus
dipasangi alert di production?

<details><summary>Petunjuk</summary>

Flink UI ➜ job ➜ kotak source ➜ Metrics ➜ `pendingRecords` dan `numRecordsInPerSecond`.
Ingat: offset di Kafka baru diperbarui saat checkpoint (📝 10.14).
</details>

---

### C7 — Validasi data + DLQ dengan side output ⭐⭐⭐

**Misi.** Sekarang pesan rusak hanya dicatat di log (`LOG.warn`) lalu hilang. Buat versi Step 4
yang mengirim pesan bermasalah ke topic **`sibs.public.accounts.dlq`**, lengkap dengan alasannya.

Pesan dianggap bermasalah jika:
- bukan JSON valid, atau `account_no`/`op` kosong;
- `balance` negatif atau bukan angka;
- `currency` bukan `IDR`, `USD`, atau `SGD`;
- `source.lsn` tidak ada.

**Kriteria lulus.**
- Kirim 4 pesan rusak (satu per jenis) + 1 pesan valid. Hanya yang valid masuk ODS; 4 lainnya ada
  di topic DLQ dengan isi `{"reason": "...", "raw": "...pesan asli..."}`.
- Job tetap RUNNING sepanjang tes.

**Refleksi.** Pesan di DLQ tidak berguna kalau tidak ada yang mengurusnya. Siapa yang memantaunya,
dan bagaimana cara memasukkan kembali pesan yang sudah diperbaiki?

<details><summary>Petunjuk</summary>

- Ganti `RichFlatMapFunction` dengan `ProcessFunction<String, AccountChange>`. Pesan valid:
  `out.collect(c)`. Pesan rusak: `ctx.output(DLQ_TAG, ...)`.
- `OutputTag<String> DLQ_TAG = new OutputTag<>("dlq") {};` (perhatikan `{}`: membuat class anonim
  supaya Flink tahu tipe isinya).
- Ambil aliran DLQ: `parsed.getSideOutput(DLQ_TAG)`, lalu `.sinkTo(KafkaSink...)`. `KafkaSink` sudah
  ada di `flink-connector-kafka`.
- Untuk membuat JSON `reason`/`raw`, pakai `ObjectMapper` juga, jangan menyambung teks (tanda `"`
  di dalam pesan asli akan merusak JSON-mu).
</details>

---

### C8 — Mutasi per menit dan deteksi rekening "sibuk" ⭐⭐⭐

**Misi.** Tugas minggu 6 dalam bentuk konkret. Dari topic yang sama, hitung **per rekening per 1
menit** (tumbling window, *event time* = `last_txn_ts`):
- jumlah mutasi, total setoran, total penarikan (mutasi = `after.balance − before.balance`, hanya
  `op = 'u'`);
- `is_suspicious = TRUE` jika jumlah mutasi > 10 dalam satu menit.

Tulis hasilnya ke tabel baru `ods_account_activity_1m` (PK: `account_no, window_start`).

**Kriteria lulus.**
- `CALL simulate_transactions(60, 0.1);` menghasilkan baris dengan `is_suspicious = TRUE`.
- Jumlah mutasi per menit cocok dengan hitungan manual dari pesan di Kafka untuk satu rekening.
- Uang tetap `DECIMAL`, tidak ada `DOUBLE` di mana pun.

**Refleksi.** Apa yang terjadi pada window yang sudah ditutup kalau pesan perubahan untuk menit itu
datang terlambat 2 menit? Apakah itu bisa terjadi dengan CDC?

<details><summary>Petunjuk</summary>

- Event time di `CREATE TABLE` sumber, tambahkan kolom terhitung dan watermark:
  ```sql
  ts AS TO_TIMESTAMP_LTZ(COALESCE(`after`.last_txn_ts, `before`.last_txn_ts), 3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
  ```
- Pakai `'format' = 'json'` (aliran append), bukan changelog. Window TVF butuh aliran append.
- **Kalau window tidak pernah mengeluarkan hasil:** topic punya 3 partition, padahal rekening hanya
  sedikit. Partition yang tidak pernah menerima pesan menahan watermark. Cari opsi
  `table.exec.source.idle-timeout`.
- `GREATEST(0, ...)` di simulator membuat beberapa "penarikan" bernilai 0. Putuskan: dihitung
  sebagai mutasi atau tidak?
</details>

---

### C9 — Stop dengan savepoint, lanjut tanpa kehilangan data ⭐⭐

**Misi.** Kriteria "selesai" minggu 7, dibuktikan.
1. Jalankan simulator panjang (`CALL simulate_transactions(300, 0.2);`).
2. Di tengah jalan, **stop** Step 3 dengan savepoint (bukan cancel).
3. Tunggu simulator selesai, lalu jalankan lagi Step 3 **dari savepoint**.

**Kriteria lulus.** Saldo semua rekening di `ods_account` sama dengan `sibs-db`, dan kamu bisa
menunjukkan (dari Flink UI ➜ Checkpoints ➜ *Restored*) bahwa job memang dipulihkan dari savepoint.

**Refleksi.** Apa bedanya `flink stop` dan `flink cancel`? Kalau kamu mengubah query Step 3 (mis.
menambah kolom), apakah savepoint lama masih bisa dipakai? Coba.

<details><summary>Petunjuk</summary>

- `flink stop --savepointPath <folder> <job-id>` lalu `flink run -s <path-savepoint> ...`.
- Kalau gagal dengan error file tidak ditemukan: JobManager dan TaskManager adalah **container
  berbeda**. Folder `/tmp/...` di satu container tidak terlihat dari container lain. Mount satu
  folder yang sama ke keduanya di `docker-compose.yml`.
- Untuk refleksi: cari tentang *operator uid* dan kenapa job SQL sulit dipulihkan setelah query-nya
  diubah.
</details>

---

### C10 — Replication slot yang menggendut ⭐⭐

**Misi.** Tunjukkan risiko CDC di database sumber.
1. Pause connector: `Invoke-RestMethod -Method Put http://localhost:8083/connectors/sibs-accounts-connector/pause`.
2. Jalankan simulator ribuan transaksi.
3. Ukur berapa besar WAL yang **ditahan** oleh slot `sibs_debezium`.
4. Resume connector, ukur lagi.

**Kriteria lulus.** Angka ukuran WAL sebelum pause, saat pause, dan setelah resume.

**Refleksi.** Di SIBS production, Qlik mati satu akhir pekan. Apa dampaknya ke **core banking**
(bukan ke ODS)? Siapa yang harus dihubungi, dan pertanyaan apa yang kamu bawa ke tim Qlik/DBA?

<details><summary>Petunjuk</summary>

```sql
SELECT slot_name, active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS wal_ditahan
FROM pg_replication_slots;
```
Konsep yang relevan: replication slot (2.14) = "pembatas buku" yang mencegah log dibuang.
</details>

---

### C11 — Tabel kedua + join: `ods_customer_account` ⭐⭐⭐

**Misi.** Tambahkan tabel `customers (cif_no PK, full_name, phone_no, segment)` di `sibs-db`,
alirkan lewat Debezium, lalu buat tabel ODS gabungan:

`ods_customer_account (account_no PK, cif_no, full_name, phone_masked, segment, balance, status, is_deleted)`

dengan `phone_masked` seperti `0812****7890` (Bagian 8, poin 7: PII).

**Kriteria lulus.**
- UPDATE `segment` nasabah di sumber ➜ **semua** rekening nasabah itu ikut berubah di ODS.
- UPDATE saldo ➜ hanya baris rekening itu yang berubah.
- Rekening yang `cif_no`-nya belum ada di `customers` tetap muncul (kolom nasabah NULL).
- Nomor HP asli tidak pernah tersimpan di ODS.

**Refleksi.** Berapa besar state join ini kalau ada 10 juta rekening dan 5 juta nasabah? Bandingkan
dengan alternatif: dua tabel ODS terpisah dan join dilakukan di database/API saat dibaca.

<details><summary>Petunjuk</summary>

- Debezium: `REPLICA IDENTITY FULL`, tambahkan ke `table.include.list`, kirim ulang config (PUT).
- Kalau join dua aliran `'format' = 'json'` biasa, setiap UPDATE dianggap baris baru dan hasil join
  berlipat ganda. Dua pilihan: dedup dulu (Top-N per key, seperti Step 3) di kedua sisi, **atau**
  coba `'format' = 'debezium-json'`, yang membuat Flink membaca pesan sebagai changelog (+I/-U/+U/-D,
  lihat 2.3). Bandingkan keduanya.
- Masking: `CONCAT(SUBSTRING(...), '****', ...)` atau fungsi `REGEXP_REPLACE`.
</details>

---

### C12 — Unit test parser tanpa Docker ⭐⭐

**Misi.** Tulis unit test JUnit 5 untuk `DebeziumJsonParser` (atau parser C7) yang mencakup minimal:
snapshot, insert, update, delete (data dari `before`), JSON rusak, `op` tidak dikenal (`t`),
`balance` dengan desimal (`"0.10"` harus tetap `0.10`, bukan `0.1`).

**Kriteria lulus.** Build (6.2) menjalankan test dan gagal kalau satu test gagal. Coba rusak
parsernya dengan sengaja (mis. hapus fallback ke `before`) dan pastikan test-nya merah.

**Refleksi.** Test mana yang paling penting untuk data bank, dan kenapa?

<details><summary>Petunjuk</summary>

- `pom.xml` belum punya JUnit: tambahkan `junit-jupiter` (scope `test`) dan `maven-surefire-plugin`.
  Test berjalan saat build; `-q` menyembunyikan output kecuali ada yang gagal.
- `Collector` untuk test: `new ListCollector<>(list)` dari `org.apache.flink.api.common.functions.util`.
- `mapper` dibuat di `open()`. Di test, panggil `parser.open(null)` dulu. Kenapa itu aman di sini?
- `BigDecimal("0.10").equals(BigDecimal("0.1"))` bernilai **false**. Kapan pakai `equals`, kapan
  `compareTo`?
</details>

---

### C13 — Code review kode sendiri ⭐⭐

**Misi.** Baca ulang Step 3 dan Step 4 sebagai reviewer. Temukan minimal **5** hal yang perlu
diperbaiki atau dipertanyakan, tulis dalam format: *lokasi (file:baris) – masalah – dampak –
usulan*. Beberapa pertanyaan untuk memancing:
- Ada kolom yang dihitung dua kali di Step 3?
- Di Step 4, `c.cdcSeq == null ? 0L : c.cdcSeq`: apa yang terjadi pada rekening yang **sudah ada**
  di ODS kalau pesannya tidak punya `lsn`? Dan rekening yang **belum** ada?
- `addSink` sudah *deprecated* (📝 10.6). Apa risikonya kalau dibiarkan?
- Password di `JobConfig` punya nilai default. Masalah di production?
- Apa yang terjadi kalau Debezium mengirim `op = 't'` (TRUNCATE) di Step 3 dibanding Step 4?

**Kriteria lulus.** Daftar temuan + minimal 2 di antaranya sudah diperbaiki dan dites.

---

### C14 — 👑 Migrasi ke format Qlik

**Misi.** Proyek akhir, paling dekat dengan pekerjaan sebenarnya. Buat **Step 5**: job yang membaca
pesan berformat Qlik dari topic `qlik.sibs.accounts` dan menulis ke tabel baru `ods_account_qlik`,
dengan semua jaminan yang sudah kamu pelajari (upsert, soft delete, anti pesan basi, DLQ, test).

Isi topic dengan:
```powershell
Get-Content scripts\sample-data\qlik-format-reference.txt | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic qlik.sibs.accounts --reader-property parse.key=true --reader-property "key.separator=|"
```

**Kriteria lulus.**
- Hasil akhir `ods_account_qlik` sama dengan tabel hasil 6.6 (1001 = 2.000.000, 1003 soft delete, dst.).
- Kirim ulang file yang sama sekali lagi (duplikat) ➜ ODS tidak berubah.
- Buat sendiri satu pesan Qlik "basi" untuk 1001 ➜ ditolak.
- Operasi `REFRESH` diperlakukan seperti INSERT (Bagian 8, poin 5).
- Unit test untuk parser Qlik (C12).
- Satu halaman catatan: apa saja yang **berbeda** dari Debezium, dan daftar pertanyaan yang masih
  harus dikonfirmasi ke tim Qlik (lihat "Pertanyaan untuk dibawa ke rapat tim", Bagian 8).

**Jebakan yang harus kamu temukan sendiri** (cek setelah selesai):

<details><summary>Buka setelah selesai</summary>

1. `changeSequence` panjangnya 35 digit. `BIGINT` maksimal 19 digit (9.223.372.036.854.775.807).
   Kalau kamu memakai `BIGINT`/`Long`, nilainya error atau rusak. Pilihan: `DECIMAL(38,0)` /
   `BigDecimal`, atau dibandingkan sebagai teks (aman hanya jika panjangnya **selalu** sama; tanyakan
   ke tim Qlik).
2. Nama kolom Qlik huruf besar (`ACCOUNT_NO`), Debezium huruf kecil. Pencocokan JSON peka huruf.
3. `LAST_TXN_TS` dikirim sebagai **teks** `"2026-11-28 09:00:00"`, bukan epoch milidetik. Zona
   waktunya apa? (Bagian 8, poin 6.)
4. Pada DELETE, data ada di `message.data`, bukan di `beforeData`. Jangan bawa asumsi `before`/`after`
   dari Debezium.
5. Key pesan berupa teks `1001`, bukan JSON `{"account_no":"1001"}`.
</details>

---

### Setelah semua challenge

Kalau C1–C14 selesai, kamu sudah mengerjakan versi kecil dari hampir semua tanggung jawab DE di
📝 10.23. Langkah berikutnya: tulis ringkasan satu halaman "apa yang akan saya ubah sebelum
pipeline ini masuk production", lalu diskusikan dengan tim.
