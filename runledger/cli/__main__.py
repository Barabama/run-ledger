"""允许 ``python -m runledger.cli`` 运行。"""

from . import main

if __name__ == "__main__":
    raise SystemExit(main())
