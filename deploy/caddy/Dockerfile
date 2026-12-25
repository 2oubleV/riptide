# Caddy as a non root user. The official image runs as root; the only things that need
# changing are the owner of the two state directories (certificates live in /data).
# Port 80 and 443 are bound without any capability thanks to the sysctl set in the compose file.
FROM caddy:2.11.9-alpine

RUN adduser -D -H -u 10002 caddy \
    && mkdir -p /data /config \
    && chown -R 10002:10002 /data /config

USER 10002:10002
