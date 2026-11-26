# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md) · [參與貢獻](../../CONTRIBUTING.md)

升級 Dask、Xarray 或 Zarr 前，可以用這個工具重跑幾個寫入案例。ChunkFence 會產生答案已知的小型陣列，測試分塊、分片和追加，然後從暫存的 Zarr 儲存區讀回，逐項核對形狀、資料型別和數值。

## 安裝與執行

需要 Python 3.12 以上和 Zarr 3.4.2 以上。請在要檢查的 Python 環境中，從 ChunkFence 原始碼目錄執行：

```console
python -m pip install -e ".[check]"
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
python -m chunkfence run --format json
```

先看對照案例能否讀回原值，再看完整報告。JSON 會列出相依套件版本和各案例結果。一般執行時每案重複三次，工作程序的預設時限為十五秒。若是在檢查已安裝的套件組合，可用 `python -m pip install --no-deps -e .` 保留原版本。該環境必須先具備 NumPy、Dask Array、Xarray 和 Zarr。

- `0`：所有選定案例都精確讀回預期數值。
- `1`：讀回有差異，或因例外、逾時等原因無法確認結果。
- `2`：指令參數、套件載入或其他執行準備出錯。

案例使用合成資料與本機暫存目錄。Windows 上的 Zarr 事件迴圈需要本機迴路連線。若無法確認工作程序是否已結束，報告會提示可能留有暫存檔。結果僅適用於已執行的案例，無法代表實際資料、遠端儲存服務或多程序寫入的完整驗證。案例來源見[參考資料](../REFERENCES.md)。

授權採用 [MIT](../../LICENSE)。
