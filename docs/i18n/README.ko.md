# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md) · [기여 안내](../../CONTRIBUTING.md)

Dask, Xarray, Zarr를 업그레이드하기 전에 대표적인 쓰기 경로를 점검합니다. 예상 결과를 아는 작은 배열을 만들어 임시 Zarr 스토어에서 청크, 샤드, 이어 쓰기 동작을 실행합니다. 그런 다음 데이터를 다시 읽어 배열의 모양, 자료형과 각 원소의 값을 비교합니다.

## 설치와 실행

Python 3.12 이상과 Zarr 3.4.2 이상이 필요합니다. 검사할 Python 환경을 선택한 다음 ChunkFence 소스 디렉터리에서 실행합니다.

```console
python -m pip install -e ".[check]"
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
python -m chunkfence run --format json
```

대조 케이스가 통과했는지 먼저 확인한 뒤 전체 결과를 확인하세요. JSON에는 의존 패키지 버전과 케이스별 판정이 들어갑니다. 기본 설정은 케이스당 세 번 실행하며 워커의 제한 시간은 15초입니다. 기존 패키지 버전을 유지한 채 확인하려면 `python -m pip install --no-deps -e .`를 사용합니다. 이 경우 NumPy, Dask Array, Xarray, Zarr가 해당 환경에 준비되어 있어야 합니다.

- `0`: 선택한 모든 케이스에서 예상 결과를 정확히 읽었습니다.
- `1`: 결과가 달라졌거나 예외, 시간 초과 등으로 확인을 마치지 못한 케이스가 있습니다.
- `2`: 인수 처리나 의존성 불러오기 등 명령 수준에서 오류가 발생했습니다.

검사는 합성 데이터와 로컬 임시 디렉터리를 사용합니다. Windows에서 Zarr의 이벤트 루프에는 로컬 루프백 연결이 필요합니다. 워커가 종료됐는지 확인할 수 없으면 임시 파일이 남을 수 있다는 안내를 표시합니다. 이 결과는 실행한 케이스에만 해당합니다. 실제 데이터, 원격 저장소, 다중 프로세스 쓰기는 대상 환경에서 별도로 검증하세요. [케이스의 출처](../REFERENCES.md)

[MIT 라이선스](../../LICENSE)를 따릅니다.
