FROM postgres:18.7-trixie
RUN apt-get update -q && apt-get install -y -q --no-install-recommends python3-venv && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/patroni && /opt/patroni/bin/pip install -q --no-cache-dir 'patroni[etcd3,psycopg3]==5.0.0' 'psycopg[binary]'
ENV PATH=/opt/patroni/bin:$PATH PATRONICTL_CONFIG_FILE=/tmp/patroni.yml
COPY patroni.sh /patroni.sh
USER postgres
ENTRYPOINT ["/bin/sh", "/patroni.sh"]
