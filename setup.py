#!/usr/bin/env python3
"""
兼容层：所有元数据以 ``pyproject.toml`` 为唯一来源。

提供 setup.py 是为了兼容仍依赖旧式安装入口的工具（部分 CI、镜像打包脚本、
以及 ``pip install --no-use-pep517`` 的旧环境）。
"""

from setuptools import setup

if __name__ == "__main__":
    setup()
