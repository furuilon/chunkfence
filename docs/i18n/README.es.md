# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md)

ChunkFence comprueba cómo se escriben y se vuelven a leer pequeños arrays en la combinación de Dask, Xarray y Zarr que tengas instalada. Genera los datos de prueba y conoce de antemano la forma, el tipo y los valores que deberían recuperarse. El informe muestra el resultado de cada caso y las versiones de las bibliotecas.

## Instalación

Se necesita Python 3.12 o posterior. El extra `[check]` instala las dependencias de comprobación, entre ellas Zarr 3.4.2 o posterior. Desde el directorio del código fuente, ejecuta los comandos con el intérprete del entorno que quieras evaluar.

```console
python -m pip install ".[check]"
python -m chunkfence --version
```

Si ya tienes NumPy, Dask Array, Xarray y Zarr en ese entorno y quieres mantener esas versiones, instala solo ChunkFence con `python -m pip install --no-deps .`.

## Primera comprobación

Empieza por el control de escritura con bloques alineados. Comprueba que la escritura y la lectura funcionan en el almacenamiento temporal del equipo.

```console
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
```

Este caso debe mostrar `PASS` y salir con código `0` si el entorno permite la operación. En Windows, el bucle de eventos de Zarr necesita conexiones de bucle local. Si el control agota el tiempo en un entorno restringido, comprueba primero que se permita ese tráfico local.

Para evaluar todos los casos y obtener un informe JSON por la salida estándar, ejecuta lo siguiente.

```console
python -m chunkfence run --format json
```

## Resultados y alcance

- `0` si todos los casos seleccionados escribieron y recuperaron exactamente los arrays esperados.
- `1` si algún caso devolvió datos distintos o quedó sin verificar, por ejemplo por una excepción o al agotar el tiempo.
- `2` si la orden no pudo iniciarse correctamente, por ejemplo por argumentos inválidos o dependencias que no se pueden cargar.

Se crean almacenes locales temporales para datos sintéticos. La prueba no toca los arrays del usuario y su alcance se limita a los casos documentados. El informe no certifica otros patrones de escritura, almacenes remotos ni flujos de producción.

[Licencia MIT](../../LICENSE) · [Contribuir](../../CONTRIBUTING.md) · [Casos y límites](../../PROJECT_SPEC.en.md)
