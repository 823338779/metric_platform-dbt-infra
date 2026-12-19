FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    RAY_USAGE_STATS_ENABLED=0 \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1 \
    MKL_NUM_THREADS=1

RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.12.1+cpu
RUN pip install --no-cache-dir "ray[default,train]==2.61.0"

WORKDIR /lab
