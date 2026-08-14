FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY dataweaver/ dataweaver/

RUN pip install --no-cache-dir -e .

ENTRYPOINT ["dataweaver"]
CMD ["--help"]
