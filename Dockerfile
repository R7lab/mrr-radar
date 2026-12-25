FROM python:3.12-slim

LABEL io.modelcontextprotocol.server.name="io.github.R7lab/mrr-radar" \
      org.opencontainers.image.title="MRR-Radar MCP Server" \
      org.opencontainers.image.description="Stripe-verified SaaS MRR leaderboard, /acquire M&A asking multiples, profit margins & founder X leads MCP server" \
      org.opencontainers.image.url="https://r7ai.xyz/mrr" \
      org.opencontainers.image.source="https://github.com/R7lab/mrr-radar" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY LICENSE trustmrr_scraper.py mrr_radar.py /app/

RUN useradd --system --no-create-home --uid 10001 appuser && \
    chown -R 10001:10001 /app

USER 10001:10001

ENTRYPOINT ["python3", "mrr_radar.py", "--stdio"]
CMD []
