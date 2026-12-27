# iopath

iopath is a lightweight I/O abstraction library that provides a common interface
across storage backends.

## Install:

iopath requires python >= 3.6.

Use one of the following ways to install:

### 1. Install from PyPI (updated nightly)
```
pip install -U iopath
```

### 2. Install from Anaconda Cloud (updated nightly)

```
conda install -c conda-forge yacs
conda install -c iopath iopath
```

### 3. Install latest from GitHub
```
pip install -U 'git+https://github.com/facebookresearch/iopath'
```

### 4. Install from a local clone
```
git clone https://github.com/facebookresearch/iopath
pip install -e iopath
```

## Reading and writing files

Use a `PathManager` to open a local path just as you would with Python's
`open`. For example, to write and read a file in a temporary directory:

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from iopath import PathManager

manager = PathManager()
with TemporaryDirectory() as directory:
    path = Path(directory) / "message.txt"
    with manager.open(path, "w") as output:
        output.write("Hello, world!")
    with manager.open(path, "r") as source:
        print(source.read())
```

Register a handler on the same manager to read from another backend.
For HTTP, replace the example URL below with a file you want to download:

```python
from iopath.common.file_io import HTTPURLHandler

manager.register_handler(HTTPURLHandler())
url = "https://example.org/example.txt"
with manager.open(url, "rb") as source:
    print(source.read(64))

local_path = manager.get_local_path(url)
```

The handler downloads the file into a local cache. Use `get_local_path` when
a library needs a filename instead of a file object. Local paths still work
without a URL prefix.

## License

This library is released under the MIT License (https://github.com/facebookresearch/iopath/blob/master/LICENSE).
