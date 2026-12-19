# PulseMQ

Sıfırdan ikili (binary) TCP çerçeve protokolü, `System.IO.Pipelines` akış okuyucusu, CRC32 doğrulamalı segmentli Write-Ahead Log (WAL) ve tüketici grubu (Consumer Group) motoru içeren .NET 10 mesaj brokerı.

![PulseMQ İkili TCP Broker Müfettişi](docs/broker-inspector.png)

## İkili tel protokolü (`PMv1`)

Hazır HTTP veya AMQP kütüphaneleri kullanmadan doğrudan TCP soketi (`127.0.0.1:9100`) üzerinde big-endian çerçeve başlığı ile çalışır:

- `Magic (2B = 0x504D)` + `Version (1B)` + `OpCode (1B)` + `CorrelationId (8B)` + `PayloadLength (4B)` + `FrameCrc32 (4B)`
- Aynı TCP soketi üzerinden eşzamanlı istek çoklama (`CorrelationId` eşlemesi) ve `4 MiB` çerçeve sınırı koruması.
- Bozuk magic, yarım/parçalanmış TCP paketleri ve `CRC32` uyuşmazlıkları `BinaryFrameCodec` katmanında reddedilir.

## Disk motoru ve teslimat garantisi

* **Segmentli WAL ve Çökme Kurtarma (`SegmentedWalLog`)**: Her kayıt `[Magic 0x57414C31][Offset][Timestamp][KeyLen][BodyLen][RecordCrc32]` yapısıyla diske yazılır ve boyut sınırı dolduğunda yeni segmente geçer (`seg-0000000000000000.wal`). Broker yeniden başlatıldığında son segmentteki yarım kalmış kesinti (torn write) baytları CRC32 kontrolüyle tespit edilip temizlenir.
* **Tüketici Grupları, Kira ve DLQ (`TopicPartition`)**: Mesajlar grup başına kira süresiyle (`leaseTimeoutMs`) teslim edilir. Süre aşımında veya `Nack` çağrısında yeniden teslim edilir; `MaxDeliveries` dolduğunda zehirli mesaj otomatik olarak `<topic>.dlq` kuyruğuna yönlendirilir. İşlenen en düşük offset checkpoint (`.chk`) dosyasına yazılır.

## Projeler

* `src/PulseMq.Core`: Sıfır dış bağımlılıklı ikili wire codec, `Crc32`, `SegmentedWalLog`, `TopicPartition` ve `PulseBrokerEngine`.
* `src/PulseMq.Client`: Çoklanmış asenkron `PulseTcpClient` SDK'sı (`Publish`, `PublishBatch`, `Poll`, `Ack`, `Nack`).
* `src/PulseMq.Server`: `TcpListener` + `PipeReader`/`PipeWriter` sunucusu ve `http://127.0.0.1:5166` web müfettişi.
* `src/PulseMq.Bench`: Soket üzerinden tekli ve toplu (batch) `msg/sec`, `MiB/sec` ve `p50/p95/p99` RTT gecikme ölçüm aracı.
* `tests/PulseMq.Tests`: TCP parça birleştirme, torn-write çökme kurtarma, kira/DLQ ve eşzamanlı TCP yayın/tüketim testleri (`4` xUnit testi).

## Ölçüm ve çalıştırma

Sunucuyu başlatmak için [Start-Broker.bat](Start-Broker.bat) veya:

```powershell
dotnet run --project src/PulseMq.Server/PulseMq.Server.csproj -c Release
```

Tel protokolü yük testini çalıştırmak için [Start-Bench.bat](Start-Bench.bat):

```powershell
dotnet run --project src/PulseMq.Bench/PulseMq.Bench.csproj -c Release -- 127.0.0.1 9100 2000 256
```

Yerel Windows loopback üzerinde ölçülen sonuç (`256 B` payload): tekli pipelined yayında `8.202 msg/sec` (`p50=0,106 ms`, `p95=0,150 ms`, `p99=0,257 ms`), 500'lük toplu çerçeve (batch) yayında `83.299 msg/sec` (`20,34 MiB/sec`).

```powershell
dotnet test PulseMq.sln -c Release
```
