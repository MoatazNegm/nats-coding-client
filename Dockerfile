# coder-client: the coder client app (from qnx-nats-client 1.4) as a container image. No key and no config file is baked in:
#   /etc/qnx/config.env   the config file (bind mount, read-only)
#   /keys                 the keys (bind mount, READ-ONLY; made before with ./keys.sh or given by the user)
#   /data                 the restart-safe state and the logs (bind mount, read-write)
# Build context (made by ../build-images.sh): app/ = this directory, wheels/ = the pinned python wheels, debs/ = git.
# The build needs no network (pip --no-index).
FROM python:3.11-slim
COPY wheels /tmp/wheels
RUN pip install --no-index --find-links /tmp/wheels --no-cache-dir --disable-pip-version-check --root-user-action=ignore \
      --target /opt/qnx/pylib nats-py==2.17.0 nkeys==0.2.1 PyNaCl==1.6.2 && rm -rf /tmp/wheels
# git and curl (the temp git repos of tasks with code, the lab git daemon, the publish scripts): Debian packages that
# build-images.sh stages from build/debs (fetched once, see ../README.md "The git packages"); no network here.
COPY debs /tmp/debs
RUN dpkg -i /tmp/debs/*.deb > /tmp/dpkg.log 2>&1 || { tail -20 /tmp/dpkg.log; exit 1; }; rm -rf /tmp/debs /tmp/dpkg.log; git --version
COPY app /opt/qnx/client
ENV QNX_CONFIG=/etc/qnx/config.env PYTHONDONTWRITEBYTECODE=1
WORKDIR /opt/qnx/client
# app.sh run = foreground: set-up when missing, start, keep running, stop on TERM (docker stop).
ENTRYPOINT ["/opt/qnx/client/app.sh"]
CMD ["run"]
