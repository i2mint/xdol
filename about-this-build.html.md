# About this build

This documentation was built on **2026-12-23 15:48 UTC** from commit ea06a29 on branch master, for **xdol 0.1.46** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.46) is behind the latest release on PyPI (0.1.47): `pip install xdol` gives newer code than these docs describe.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | ea06a29d0cdf6f69b18c4cea568401e83f39c86b |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/xdol           |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/xdol                                                                   |
| Run          | 51372966462                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | ea06a29d0cdf6f69b18c4cea568401e83f39c86b (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.28  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                                         |
|---------------|-----------------------------------------|
| theme         | auto (Sphinx theme pydata_sphinx_theme) |
| accent        | #923240                                 |
| api_generator | autosummary                             |
| ignore        | tests/, scrap/, examples/               |
| agent_outputs | true                                    |
| aggregates    | md                                      |
| ai_artifacts  | true                                    |

## Package on PyPI

Latest release: 0.1.47, newer than the documented version (0.1.46).

## Reproduce

```bash
git clone https://github.com/i2mint/xdol && cd xdol
git checkout ea06a29d0cdf6f69b18c4cea568401e83f39c86b
pip install "epythet==0.2.28"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).
