> **This repo has been migrated to [GitHub](https://github.com/thoughtsre/1-billion-rows-challenge).**

# 1 Billion Rows Challenge

This is my version of the 1 billion rows challenge (1brc) in Python.

I've kept to the original 1brc rules of only using the standard library in the language.

## To begin
1. Clone repository.
   - The Python 1brc repo is listed here as a submodule. So you need to clone this repo recursively

```shell
git clone --recurse-submodules https://gitlab.com/bzai-public/1-billion-rows-challenge.git
```

2. Generate data samples (alternatively see [README](./1brc/README.md) in `1brc` folder)
   - Create virtual environment: `python3 -m venv .venv`
   - Activate virtual environment: `source .venv/bin/activate`
   - Install requirements needed from `1brc` submodule: `pip install -r 1brc/requirements.txt`
   - Create data folder in root of this repo
   - Generate samples: `python 1brc/create_measurements.py -o data/measurements.txt -r 1000000000`

3. You are ready to start running the main scripts

## Overview
There are 3 files in here.
1. [`main_singlequeue.py`](./main_singlequeue.py)
   - This is my first failed experiment. Don't bother running.

2. [`main_parallelqueues.py`](./main_parallelqueues.py)
   - This is the implementation using parallel queues

3. [`main_prechunking.py`](./main_prechunking.py)
   - This is the final one. 
   - But it is basically the same as the implementation in `1brc`