# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md)

O ChunkFence testa a escrita e a leitura de arrays pequenos com as versões instaladas de Dask, Xarray e Zarr. A ferramenta gera os dados de teste e compara a forma, o tipo e cada valor lido com o que era esperado. O relatório registra as versões dos pacotes e o resultado de cada cenário.

## Instalação

Use Python 3.12 ou posterior. O extra `[check]` instala as dependências do teste, incluindo Zarr 3.4.2 ou posterior. Na pasta com o código-fonte, execute os comandos no ambiente Python que você vai avaliar.

```console
python -m pip install ".[check]"
python -m chunkfence --version
```

Se o ambiente já tiver NumPy, Dask Array, Xarray e Zarr, instale apenas o ChunkFence com `python -m pip install --no-deps .` para preservar as versões existentes.

## Primeiro teste

Comece pelo cenário de controle com blocos alinhados. Ele mostra se o ambiente consegue gravar e reler um array no armazenamento temporário local.

```console
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
```

Quando a leitura coincide com o array esperado, o controle mostra `PASS` e retorna `0`. No Windows, o loop de eventos do Zarr precisa de conexões locais de loopback. Se o cenário atingir o tempo limite em um ambiente restrito, verifique essa permissão antes de seguir.

Para rodar todos os cenários e emitir JSON na saída padrão, use o comando abaixo.

```console
python -m chunkfence run --format json
```

## Códigos de saída

- `0` quando todos os cenários selecionados recuperam exatamente os arrays esperados.
- `1` quando algum cenário encontra diferenças ou fica sem verificação, por exemplo por uma exceção ou por exceder o tempo limite.
- `2` quando um erro impede a execução do comando, como argumentos inválidos ou dependências indisponíveis.

Os testes criam arrays sintéticos em diretórios temporários e abrangem apenas os casos documentados. Use testes próprios da aplicação para validar seus dados, o armazenamento remoto e o fluxo completo de produção.

[Licença MIT](../../LICENSE) · [Como contribuir](../../CONTRIBUTING.md) · [Cenários e limites](../../PROJECT_SPEC.en.md)
