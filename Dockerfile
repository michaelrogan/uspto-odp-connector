# USPTO ODP Patent-Filings MCP connector — for public hosting.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# Required — your ODP API key (the SAME key your USPTO connector uses):
#   USPTO_ODP_API_KEY=your_key   (or it also reads USPTO_API_KEY)
# A PatentSearch (patentsview) key will NOT work here — ODP keys only.
# Optional: ODP_APPLICANT_FACET (facet field for top_filers), ODP_MAX_RPS.
# PORT is injected by the host; the server binds to it automatically.
CMD ["python", "server.py"]
