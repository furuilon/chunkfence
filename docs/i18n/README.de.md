# ChunkFence

ChunkFence prüft ausgewählte Schreibpfade von Dask, Xarray und Zarr. Es schreibt kleine Arrays mit bekannten Werten in temporäre Zarr-Speicher und liest sie zurück. Der Bericht enthält die Paketversionen und das Ergebnis jedes Szenarios.

[English](../../README.md) · [简体中文](../../README.zh-CN.md) · [Mitwirken](../../CONTRIBUTING.md)

## Installation

Benötigt werden Python 3.12 oder neuer und Zarr ab 3.4.2. Führe den Befehl im Quellverzeichnis in einer virtuellen Umgebung aus. Die Zusatzabhängigkeiten `[check]` installieren NumPy, Dask Array, Xarray und Zarr.

```console
python -m pip install ".[check]"
chunkfence --version
```

Soll die bereits installierte Kombination geprüft werden, installiere dort mit `python -m pip install --no-deps .`. Alle vier Bibliotheken müssen bereits vorhanden sein.

## Einen Kontrolllauf starten

```console
chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
```

Der Kontrolllauf sollte `PASS` melden. Unter Windows benötigt die Zarr-Ereignisschleife lokale Loopback-Sockets. Prüfe diese Voraussetzung, falls der Kontrolllauf in einer eingeschränkten Umgebung sein Zeitlimit erreicht.

Führe anschließend alle konfigurierten Szenarien aus. Sie umfassen unter anderem automatische Shards und nicht ausgerichtete Chunks.

```console
chunkfence run --format json
```

Standardmäßig läuft jedes Szenario dreimal, mit einem Zeitlimit von 15 Sekunden pro Szenario. JSON erscheint auf der Standardausgabe. Du kannst den Befehl auch mit `python -m chunkfence run --format json` aufrufen.

| Code | Bedeutung |
| --- | --- |
| `0` | Bei allen gewählten Szenarien stimmen Form, Datentyp und Werte mit den erwarteten Daten überein |
| `1` | Mindestens ein Szenario lieferte abweichende Werte oder konnte nicht geprüft werden |
| `2` | Der Aufruf konnte nicht ausgeführt werden, etwa wegen ungültiger Argumente oder fehlender Abhängigkeiten |

## Grenzen

Geprüft werden die aufgeführten synthetischen Fälle mit lokalen, temporären Zarr-Speichern. Ein erfolgreicher Lauf sagt nichts über die Korrektheit eigener Daten, Objektspeicher oder paralleler Schreibvorgänge aus mehreren Prozessen aus. Bei einem Fehlschlag hilft der Bericht, das Szenario mit den protokollierten Versionen einzugrenzen.

[Szenarien und Grenzen](../../PROJECT_SPEC.en.md) · [MIT-Lizenz](../../LICENSE)
