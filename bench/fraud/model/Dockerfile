# Pinned training environment for the W1 scoring model (T33). Python runs only in this
# container, never on the host. Build and run (on rdl-dev2, inside the Docker lock):
#   docker build -t rdl-fraud-train:local bench/fraud/model
#   docker run --rm -v "$PWD/<dir>:/work" rdl-fraud-train:local \
#       --train /work/train.csv --test /work/test.csv --out /work/model
FROM python:3.14.11-slim-bookworm@sha256:b295aff0442bf828c71e01c8e6f4eab2076635fd84acc31099132efda6baffb7
# XGBoost's OpenMP runtime.
RUN apt-get update \
 && apt-get install -y --no-install-recommends libgomp1 \
 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /opt/train/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /opt/train/requirements.txt
COPY train.py /opt/train/train.py
ENTRYPOINT ["python", "/opt/train/train.py"]
