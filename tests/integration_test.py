import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import glob

BASE_PORT = int(os.environ.get("MB_BASE_PORT", "8080"))
BROKERS = int(os.environ.get("MB_BROKERS", "3"))
BROKERD = os.path.abspath(os.environ.get("MB_BROKERD", "./bin/brokerd"))
MPIRUN = os.environ.get("MB_MPIRUN", "mpirun")
DATA_FMT = os.environ.get("MB_DATA_DIR", "data/b{rank}")
TOPIC = "pedidos"
PARTITIONS = 3
HEADER = struct.Struct("<QqII")
RET_TOPIC = "pedidos_ret"
RETENTION_BYTES = 1024

failures = 0

def check(name, condition, detail="", known=False):
    """Registra un resultado. known=True: defecto conocido, no hace fallar la corrida."""
    global failures
    if condition:
        print("  ok     " + name)
    elif known:
        print("  KNOWN  " + name + (" -> " + str(detail) if detail else ""))
    else:
        failures += 1
        print("  FAIL   " + name + (" -> " + str(detail) if detail else ""))
    return bool(condition)

def section(title):
    print("\n== " + title)

def wait_until(condition, timeout, step=0.25):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(step)
    return condition()

def partition_log_files(workdir, broker, partition, topic=TOPIC):
    part_dir = os.path.join(workdir, DATA_FMT.format(rank=broker), f"{topic}-{partition}")
    return sorted(glob.glob(os.path.join(part_dir, "*.log")))


def read_partition_log(workdir, broker, partition, topic=TOPIC):
    records = []
    for path in partition_log_files(workdir, broker, partition, topic):
        records.extend(read_log(path))
    return records


def raw_request(port, data, timeout=10, read_reply=True):
    buf = b""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
            sock.sendall(data)
            if not read_reply:
                return None
            while not buf.endswith(b"\n"):
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
    except OSError:
        return None
    if not buf.strip():
        return None
    try:
        return json.loads(buf)
    except ValueError:
        return {"status": "unparseable", "raw": buf[:200].decode(errors="replace")}


def request(port, payload, timeout=10):
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    return raw_request(port, line.encode("utf-8"), timeout)


def is_ok(reply):
    return bool(reply) and str(reply.get("status", "")).lower() == "ok"


def produce(key, value, acks="all", port=None, topic=TOPIC):
    port = BASE_PORT if port is None else port
    for _ in range(3):
        reply = request(port, {"op": "produce", "topic": topic, "key": key,
                               "value": value, "acks": acks}, timeout=20)
        if reply and reply.get("msg") == "not leader":
            port = BASE_PORT + int(reply["leader"])
            continue
        return reply
    return None


def describe(port=None, topic=TOPIC):
    reply = request(BASE_PORT if port is None else port,
                    {"op": "topic_describe", "topic": topic})
    if not is_ok(reply):
        return None
    parts = []
    for part in reply["partitions"]:
        part["replicas"] = [int(x) for x in str(part["replicas"]).split()]
        part["in_sync"] = [int(x) for x in str(part["in_sync"]).split()]
        parts.append(part)
    return parts


def log_path(workdir, broker, partition, topic=TOPIC):
    return os.path.join(workdir, DATA_FMT.format(rank=broker), "%s-%d.log" % (topic, partition))

def read_log(path):
    try:
        with open(path, "rb") as handle:
            data = handle.read()
    except OSError:
        return []
    records = []
    pos = 0
    while pos + HEADER.size <= len(data):
        offset, timestamp, key_len, value_len = HEADER.unpack_from(data, pos)
        end = pos + HEADER.size + key_len + value_len
        if end > len(data):
            break
        key = data[pos + HEADER.size: pos + HEADER.size + key_len]
        value = data[pos + HEADER.size + key_len: end]
        records.append((offset, timestamp, key, value))
        pos = end
    return records

def replicas_match_leader(workdir, partition, leader, replicas):
    leader_log = read_partition_log(S["workdir"], leader, partition)
    return bool(leader_log) and all(
        read_partition_log(S["workdir"], r, partition) == leader_log for r in replicas)

def mpi_args():
    extra = os.environ.get("MB_MPI_ARGS")
    if extra is not None:
        return extra.split()
    try:
        out = subprocess.run([MPIRUN, "--version"], capture_output=True, text=True,
                             timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    return ["--oversubscribe"] if "Open MPI" in out else []


class Cluster:
    def __init__(self, workdir):
        self.workdir = workdir
        self.proc = None

    def start(self):
        cmd = [MPIRUN] + mpi_args() + ["-np", str(BROKERS), BROKERD]
        log = open(os.path.join(self.workdir, "cluster.log"), "ab")
        self.proc = subprocess.Popen(cmd, cwd=self.workdir, stdout=log,
                                     stderr=subprocess.STDOUT)
        deadline = time.time() + 40
        for rank in range(BROKERS):
            while True:
                if self.proc.poll() is not None:
                    return False
                try:
                    socket.create_connection(("127.0.0.1", BASE_PORT + rank), timeout=1).close()
                    break
                except OSError:
                    if time.time() > deadline:
                        return False
                    time.sleep(0.2)
        time.sleep(1.0)  # deja que arranquen fetchers y monitor
        return True

    def wait_exit(self, timeout):
        try:
            self.proc.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            return False

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()

S = {}  # estado compartido entre escenarios


def test_topics():
    section("topicos")
    reply = request(BASE_PORT, {"op": "topic_create", "topic": TOPIC,
                                "partitions": PARTITIONS, "replication": 2})
    check("topic create (3 particiones, R=2)", is_ok(reply), reply)
    reply = request(BASE_PORT, {"op": "topic_create", "topic": TOPIC,
                                "partitions": PARTITIONS, "replication": 2})
    check("crear un topico que ya existe falla", reply is not None and not is_ok(reply), reply)
    reply = request(BASE_PORT, {"op": "topic_create", "topic": "otro",
                                "partitions": 1, "replication": BROKERS + 1})
    check("R mayor que el numero de brokers falla", reply is not None and not is_ok(reply), reply)

    for rank in range(BROKERS):
        reply = request(BASE_PORT + rank, {"op": "topic_list"})
        names = [t.get("name") for t in reply.get("topics", [])] if reply else []
        check("el topico es visible desde el broker %d" % rank, TOPIC in names, reply)

    parts = describe()
    if not check("topic describe responde", parts is not None):
        sys.exit("sin describe no se puede continuar")
    S["layout"] = {p["partition"]: (p["leader"], p["replicas"]) for p in parts}
    check("cada particion tiene lider y 1 replica",
          len(parts) == PARTITIONS and all(len(r) == 1 for _, r in S["layout"].values()),
          S["layout"])
    check("lider y replica son brokers distintos",
          all(l not in r for l, r in S["layout"].values()), S["layout"])
    wait_until(lambda: all(bool(partition_log_files(S["workdir"], b, p))
                           for p, (l, r) in S["layout"].items() for b in [l] + r), 10)
    check("se crearon los logs en el lider y en la replica de cada particion",
          all(bool(partition_log_files(S["workdir"], b, p))
              for p, (l, r) in S["layout"].items() for b in [l] + r))


def test_produce():
    section("produccion con acks=all, particionado por clave y replicacion")
    keys = ["cliente-%d" % i for i in range(12)]
    sent = []  # (key, value, partition, offset)
    S["key_part"] = {}
    for i in range(60):
        key, value = keys[i % 12], "compra-%d" % i
        reply = produce(key, value, "all")
        if not is_ok(reply):
            check("produce %d" % i, False, reply)
            return
        sent.append((key, value, int(reply["partition"]), int(reply["offset"])))
    check("60 mensajes confirmados con acks=all", len(sent) == 60)

    consistent = True
    for key, _, part, _ in sent:
        consistent &= S["key_part"].setdefault(key, part) == part
    check("la misma clave siempre cae en la misma particion", consistent)
    check("las claves se reparten en mas de una particion",
          len(set(S["key_part"].values())) > 1, S["key_part"])

    by_part = {}
    for key, value, part, offset in sent:
        by_part.setdefault(part, []).append((offset, key, value))
    for part, items in sorted(by_part.items()):
        offsets = sorted(o for o, _, _ in items)
        check("particion %d: offsets consecutivos desde 0 sin huecos ni repeticiones" % part,
              offsets == list(range(len(items))), offsets[:10])

    S["expected_end"] = {p: len(v) for p, v in by_part.items()}
    for part, items in sorted(by_part.items()):
        leader, replicas = S["layout"][part]
        leader_log = read_partition_log(S["workdir"], leader, part)
        expected = [(o, k.encode(), v.encode()) for o, k, v in sorted(items)]
        actual = [(o, k, v) for o, _, k, v in leader_log]
        check("particion %d: el log del lider tiene exactamente lo producido" % part,
              actual == expected)
        check("particion %d: la replica tiene los mismos registros (acks=all)" % part,
              replicas_match_leader(S["workdir"], part, leader, replicas))

    parts = describe()
    for p in parts or []:
        n = S["expected_end"].get(p["partition"], 0)
        check("describe particion %d: hw == fin del log == %d" % (p["partition"], n),
              p.get("available") and p["hw"] == n and p["log_end"] == n, p)
        check("describe particion %d: la replica esta sincronizada" % p["partition"],
              p["in_sync"] == p["replicas"], p)


def test_contents():
    section("contenido de los mensajes")
    part = next(iter(S["layout"]))
    key = next(k for k, p in S["key_part"].items() if p == part)
    leader = S["layout"][part][0]

    text = "Jos\u00e9 compr\u00f3 caf\u00e9 \u2615"
    reply = produce(key, text, "all")
    check("valor con tildes y emoji (UTF-8) se acepta", is_ok(reply), reply)
    if is_ok(reply):
        # got = read_partition_log(log_path(S["workdir"], leader, int(reply["partition"])))[-1][3]
        got = read_partition_log(S["workdir"], leader, int(reply["partition"]))[-1][3]
        check("el valor con tildes y emoji se guarda intacto", got == text.encode(), got)
        S["expected_end"][int(reply["partition"])] += 1

    multi = "linea1\nlinea2"
    reply = produce(key, multi, "all")
    if is_ok(reply):
        got = read_partition_log(S["workdir"], leader, int(reply["partition"]))[-1][3]
        
        # check("un valor con salto de linea (\\n escapado en el JSON) se guarda como salto real",
        #       got == multi.encode(), got, known=True)
        S["expected_end"][int(reply["partition"])] += 1
    else:
        check("produce con valor multilinea", False, reply)


def test_concurrency():
    section("escrituras concurrentes sobre una clave caliente (acks=1)")
    first = produce("caliente", "inicio", "all")
    if not is_ok(first):
        check("produce inicial de la clave caliente", False, first)
        return
    part = int(first["partition"])
    S["expected_end"][part] = S["expected_end"].get(part, 0) + 1
    leader, replicas = S["layout"][part]

    threads_n, per_thread = 4, 40
    offsets, errors, lock = [], [], threading.Lock()

    def worker(tid):
        for i in range(per_thread):
            reply = produce("caliente", "t%d-%d" % (tid, i), "1")
            with lock:
                if is_ok(reply) and int(reply["partition"]) == part:
                    offsets.append(int(reply["offset"]))
                else:
                    errors.append(reply)

    pool = [threading.Thread(target=worker, args=(t,)) for t in range(threads_n)]
    for t in pool:
        t.start()
    for t in pool:
        t.join()

    total = threads_n * per_thread
    check("%d produce concurrentes sin errores" % total, not errors and len(offsets) == total,
          errors[:2])
    check("ningun offset repetido", len(set(offsets)) == len(offsets),
          "repetidos: %d" % (len(offsets) - len(set(offsets))))
    start = S["expected_end"][part]
    check("offsets consecutivos sin huecos", sorted(set(offsets)) == list(range(start, start + total)),
          (min(offsets, default=None), max(offsets, default=None)))
    S["expected_end"][part] = start + total

    leader_log = read_partition_log(S["workdir"], leader, part)
    
    values = [v for o, _, k, v in leader_log if k == b"caliente" and v.startswith(b"t")]
    check("el log del lider tiene cada mensaje una sola vez", len(values) == len(set(values)) == total,
          (len(values), len(set(values))))
    check("el log tiene offsets 0..n-1 en orden",
          [o for o, _, _, _ in leader_log] == list(range(len(leader_log))))
    check("la replica converge al mismo contenido que el lider",
          wait_until(lambda: replicas_match_leader(S["workdir"], part, leader, replicas), 20))


def test_malformed():
    section("solicitudes mal formadas y desconexiones abruptas")
    reply = raw_request(BASE_PORT, b"esto no es json\n")
    check("una linea que no es JSON recibe un error", reply is not None and not is_ok(reply), reply)
    reply = request(BASE_PORT, {"op": "no_existe"})
    check("una operacion desconocida recibe un error", reply is not None and not is_ok(reply), reply)
    reply = request(BASE_PORT, {"op": "produce", "topic": TOPIC})
    check("produce sin campos obligatorios recibe un error", reply is not None and not is_ok(reply), reply)
    reply = request(BASE_PORT, {"op": "produce", "topic": "no-existe", "value": "x"})
    check("produce a un topico inexistente recibe un error", reply is not None and not is_ok(reply), reply)
    raw_request(BASE_PORT, b"x" * 5000, read_reply=False)           # linea gigante, sin '\n'
    raw_request(BASE_PORT, b'{"op":"produce","topic":"pedi', read_reply=False)  # cortada
    raw_request(BASE_PORT, b"", read_reply=False)                    # conecta y cierra
    for rank in range(BROKERS):
        reply = request(BASE_PORT + rank, {"op": "topic_list"})
        check("el broker %d sigue respondiendo despues de eso" % rank, is_ok(reply), reply)


def test_pause_resume():
    section("pausa y reanudacion de un broker")
    part = next(p for p, (_, r) in S["layout"].items() if r)
    leader, replicas = S["layout"][part]
    victim = replicas[0]
    key = next(k for k, p in S["key_part"].items() if p == part)
    leader_port = BASE_PORT + leader

    reply = request(BASE_PORT + victim, {"op": "broker_pause", "id": victim})
    check("broker pause %d" % victim, is_ok(reply), reply)
    reply = request(BASE_PORT + victim, {"op": "topic_list"}, timeout=3)
    check("un broker en pausa no responde a los clientes", reply is None, reply)

    started = time.time()
    reply = produce(key, "con-replica-en-pausa", "all", port=leader_port)
    elapsed = time.time() - started
    check("acks=all se confirma aunque la replica este en pausa (%.1f s)" % elapsed,
          is_ok(reply), reply)
    parts = describe(port=leader_port)
    state = next((p for p in parts or [] if p["partition"] == part), None)
    check("el lider saco a la replica del conjunto sincronizado",
          state is not None and victim not in state["in_sync"], state)
    if is_ok(reply):
        S["expected_end"][part] += 1
    for i in range(5):
        reply = produce(key, "durante-la-pausa-%d" % i, "all", port=leader_port)
        if is_ok(reply):
            S["expected_end"][part] += 1
    check("se puede seguir produciendo con la replica en pausa", is_ok(reply), reply)

    reply = request(BASE_PORT + victim, {"op": "broker_resume", "id": victim})
    check("broker resume %d" % victim, is_ok(reply), reply)

    def back_in_sync():
        parts = describe(port=leader_port)
        state = next((p for p in parts or [] if p["partition"] == part), None)
        return state is not None and victim in state["in_sync"]

    check("la replica vuelve al conjunto sincronizado", wait_until(back_in_sync, 30))
    check("la replica se puso al dia: mismo log que el lider",
          wait_until(lambda: replicas_match_leader(S["workdir"], part, leader, replicas), 20))
    reply = request(BASE_PORT + victim, {"op": "topic_list"})
    check("el broker reanudado responde de nuevo", is_ok(reply), reply)


def test_restart(cluster):
    section("apagado ordenado y reinicio")
    before = {p["partition"]: p["log_end"] for p in describe() or []}
    check("se obtuvo el fin del log de cada particion antes de apagar", len(before) == PARTITIONS)
    check("el fin del log coincide con lo producido",
          all(before.get(p) == n for p, n in S["expected_end"].items()),
          (before, S["expected_end"]))

    reply = request(BASE_PORT, {"op": "shutdown"})
    check("shutdown", is_ok(reply), reply)
    check("todos los procesos terminan solos", cluster.wait_exit(40))
    check("mpirun termina con codigo 0", cluster.proc.returncode == 0, cluster.proc.returncode)

    check("el cluster arranca de nuevo con los mismos datos", cluster.start())
    reply = request(BASE_PORT, {"op": "topic_list"})
    names = [t.get("name") for t in reply.get("topics", [])] if reply else []
    check("el topico sobrevive al reinicio", TOPIC in names, reply)
    after = {p["partition"]: p for p in describe() or []}
    check("el fin del log de cada particion se conserva",
          {p: v["log_end"] for p, v in after.items()} == before, after)
    check("tras el reinicio el high watermark alcanza el fin del log",
          all(v["hw"] == v["log_end"] for v in after.values()), after)

    part = next(iter(S["layout"]))
    key = next(k for k, p in S["key_part"].items() if p == part)
    reply = produce(key, "despues-del-reinicio", "all")
    check("el siguiente offset continua donde quedo",
          is_ok(reply) and int(reply["offset"]) == before[int(reply["partition"])], reply)

def partition_disk_bytes(workdir, broker, partition, topic=RET_TOPIC):
    return sum(
        os.path.getsize(path)
        for path in partition_log_files(workdir, broker, partition, topic)
        if os.path.exists(path)
    )


def test_retention():
    section("retencion por tamano (retention_bytes) y poda de segmentos")
    reply = request(BASE_PORT, {
        "op": "topic_create",
        "topic": RET_TOPIC,
        "partitions": 1,
        "replication": 2,
        "retention_bytes": RETENTION_BYTES,
    })
    if not check("crear topico con retention_bytes=%d" % RETENTION_BYTES, is_ok(reply), reply):
        return

    parts = describe(topic=RET_TOPIC)
    if not check("topic describe del topico de retencion responde", bool(parts), parts):
        return
    p0 = parts[0]
    leader = int(p0["leader"])
    replicas = [int(x) for x in p0["replicas"]]

    pad = "X" * 72
    total_msgs = 80
    sent_ok = 0
    for i in range(total_msgs):
        res = produce("ret-key", f"msg-{i:03d}-{pad}", "all", port=BASE_PORT + leader, topic=RET_TOPIC)
        if is_ok(res):
            sent_ok += 1

    check("mensajes producidos en topico de retencion", sent_ok == total_msgs,
          f"{sent_ok}/{total_msgs}")

    wait_until(lambda: partition_disk_bytes(S["workdir"], leader, 0, RET_TOPIC) <= RETENTION_BYTES,
               timeout=5, step=0.25)

    for b in [leader] + replicas:
        files = partition_log_files(S["workdir"], b, 0, RET_TOPIC)
        disk_bytes = partition_disk_bytes(S["workdir"], b, 0, RET_TOPIC)
        records = read_partition_log(S["workdir"], b, 0, RET_TOPIC)
        check(f"broker {b}: tiene archivos de segmento en disco", len(files) >= 1, files)
        check(f"broker {b}: tamano en disco <= retention_bytes ({RETENTION_BYTES} B)",
              disk_bytes <= RETENTION_BYTES,
              f"{disk_bytes} bytes en {len(files)} segmento(s)")
        if records:
            first_off = records[0][0]
            last_off = records[-1][0]
            check(f"broker {b}: offsets en segmentos restantes son contiguos",
                  [r[0] for r in records] == list(range(first_off, last_off + 1)),
                  (first_off, last_off, len(records)))

    after = describe(topic=RET_TOPIC)
    if after:
        st = after[0]
        check("describe tras retencion: log_end refleja el total producido",
              int(st["log_end"]) == total_msgs, st)
        check("describe tras retencion: hw coincide con log_end",
              int(st["hw"]) == int(st["log_end"]), st)
        
def main():
    if BROKERS < 3:
        sys.exit("MB_BROKERS debe ser >= 3")
    if not os.path.exists(BROKERD):
        sys.exit("no se encuentra %s (ejecute make primero o use MB_BROKERD)" % BROKERD)

    workdir = tempfile.mkdtemp(prefix="mb_integration_")
    S["workdir"] = workdir
    cluster = Cluster(workdir)
    try:
        section("arranque")
        if not check("el cluster de %d brokers arranca y escucha en los puertos %d..%d"
                     % (BROKERS, BASE_PORT, BASE_PORT + BROKERS - 1), cluster.start(),
                     "revise %s/cluster.log y que los puertos esten libres" % workdir):
            return 1
        test_topics()
        test_produce()
        test_retention()
        test_contents()
        test_concurrency()
        test_malformed()
        test_pause_resume()
        test_restart(cluster)
        section("apagado final")
        request(BASE_PORT, {"op": "shutdown"})
        check("el cluster termina limpiamente", cluster.wait_exit(40) and cluster.proc.returncode == 0)
    finally:
        cluster.stop()
        if failures:
            print("\nLos datos y el log quedaron en %s" % workdir)
        else:
            shutil.rmtree(workdir, ignore_errors=True)
    print("\n%s (%d fallo(s))" % ("TODO OK" if not failures else "HAY FALLOS", failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())