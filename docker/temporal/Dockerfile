FROM python:3.12-slim-bookworm
ARG TARGETARCH
# Pin the official CLI archive for each supported Linux platform.
RUN python - "$TARGETARCH" <<'PY'
import hashlib, io, pathlib, sys, tarfile, urllib.request

checksums = {
    "arm64": "f56b84b9df7c2cccd066e6e6bced63692b15783b7876b456410cc3d7974fbcc3",
    "amd64": "83393382bc386e64e6b18fd62e2f145662e38a130b075c9c71c4ff65eacf7894",
}
arch = sys.argv[1]
url = f"https://temporal.download/cli/archive/v1.10.2?platform=linux&arch={arch}"
with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "ontology-rsi-demo/1.0"}), timeout=120) as response:
    data = response.read()
if hashlib.sha256(data).hexdigest() != checksums[arch]:
    raise SystemExit("Unexpected Temporal CLI checksum")
binary = pathlib.Path("/usr/local/bin/temporal")
with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
    binary.write_bytes(archive.extractfile("temporal").read())
binary.chmod(0o755)
PY
RUN install -d -o 10001 -g 10001 /data
USER 10001:10001
ENV HOME=/data USER=temporal
ENTRYPOINT ["temporal"]
CMD ["server", "start-dev", "--ip", "0.0.0.0", "--db-filename", "/data/temporal.db", "--headless"]
