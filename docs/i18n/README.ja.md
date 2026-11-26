# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md) · [コントリビューション](../../CONTRIBUTING.md)

Dask、Xarray、Zarr を更新する前に、書き込みと読み戻しを確認します。正解が分かっている小さな配列を作り、一時ディレクトリの Zarr ストアに対してチャンク、シャード、追記を試します。読み戻した形状、データ型、各要素の値を期待値と照合します。

## インストールと実行

Python 3.12 以上と Zarr 3.4.2 以上が必要です。検査したい Python 環境を選び、ChunkFence のソースディレクトリで実行します。

```console
python -m pip install -e ".[check]"
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
python -m chunkfence run --format json
```

まず対照ケースが通ることを確認してから、全ケースの結果を読んでください。JSON には依存パッケージのバージョンと各ケースの判定が入ります。標準設定では各ケースを 3 回実行し、ワーカーの制限時間は 15 秒です。インストール済みの組み合わせを変えずに調べる場合は `python -m pip install --no-deps -e .` を使います。その環境には NumPy、Dask Array、Xarray、Zarr が必要です。

- `0`：指定したすべてのケースで期待どおりに読み戻せました。
- `1`：読み戻しが一致しないか、例外や時間切れなどで確認を完了できなかったケースがあります。
- `2`：引数や依存パッケージの読み込みなど、コマンド自体に問題がありました。

検査には合成データとローカルの一時領域を使います。Windows では Zarr のイベントループにローカルのループバック接続が必要です。ワーカーの停止を確認できない場合は、一時ファイルが残る可能性があることを報告します。対象は用意されたケースに限られます。実データ、リモートストレージ、複数プロセスによる書き込みは使用する環境で別途検証してください。[ケースの出典](../REFERENCES.md)

ライセンスは [MIT](../../LICENSE) です。
