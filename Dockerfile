FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install .

COPY config ./config
COPY data ./data

# The image has no .git, so the commit is passed in at build time and stamped on every run.
ARG CODE_VERSION=unknown
ENV TRENDPIPE_CODE_VERSION=${CODE_VERSION}

RUN useradd --create-home --uid 10001 app
USER app

ENTRYPOINT ["trendpipe"]
CMD ["--help"]
