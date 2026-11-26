# ChunkFence

[English](../../README.md) · [简体中文](../../README.zh-CN.md)

ChunkFence vérifie quelques écritures de petits tableaux avec les versions de Dask, Xarray et Zarr installées. Il génère les valeurs de test, relit les données après l’écriture et compare la forme, le type et chaque valeur au résultat attendu. Son rapport indique les versions des dépendances et le verdict pour chaque scénario.

## Installation

Utilisez Python 3.12 ou une version ultérieure. L’option d’installation `[check]` inclut les dépendances de vérification, dont Zarr 3.4.2 ou une version ultérieure. Depuis le répertoire des sources, exécutez les commandes avec l’interpréteur de l’environnement à tester.

```console
python -m pip install ".[check]"
python -m chunkfence --version
```

Si votre environnement contient déjà NumPy, Dask Array, Xarray et Zarr, vous pouvez conserver leurs versions en installant uniquement ChunkFence avec `python -m pip install --no-deps .`.

## Premier essai

Commencez par le scénario témoin dont les blocs sont alignés. Il vérifie que l’environnement peut écrire et relire un tableau dans le stockage temporaire local.

```console
python -m chunkfence run --scenario dask-aligned-control --repeat 1 --timeout-seconds 60
```

Ce contrôle affiche `PASS` et renvoie `0` si les données relues correspondent au tableau attendu. Sous Windows, la boucle d’événements de Zarr a besoin des connexions locales de bouclage. Si le contrôle dépasse le délai dans un environnement restreint, vérifiez que les connexions de bouclage sont autorisées.

Pour exécuter tous les scénarios et envoyer le rapport JSON sur la sortie standard, utilisez la commande suivante.

```console
python -m chunkfence run --format json
```

## Codes de sortie

- `0` si tous les tableaux relus correspondent exactement aux résultats attendus.
- `1` si un résultat diffère ou si un scénario reste invérifiable, par exemple à cause d’une exception ou d’un délai dépassé.
- `2` en cas d’erreur de commande, par exemple des arguments invalides ou une dépendance impossible à charger.

Les essais utilisent des données synthétiques dans des répertoires temporaires locaux. Ils couvrent les écritures décrites dans le projet. Pour les données réelles, les autres modes de stockage et les chaînes de production, prévoyez des tests propres à votre application.

[Licence MIT](../../LICENSE) · [Contribuer](../../CONTRIBUTING.md) · [Scénarios et limites](../../PROJECT_SPEC.en.md)
