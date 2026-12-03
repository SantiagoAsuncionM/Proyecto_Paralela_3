import argparse
import json
import os
import shlex
import socket
import subprocess
import sys
import threading
import time

BASE_PORT = int(os.environ.get("MB_BASE_PORT", "8080"))
BROKERS = int(os.environ.get("MB_BROKERS", "3"))
TOPIC = "tienda-pedidos"
CLIENTES = ["ana", "beto", "carla", "diego", "elena", "fabio"]
PRODUCTOS = [("camiseta", 12.00), ("zapatos", 45.50), ("gorra", 8.75),
             ("mochila", 30.00), ("medias", 4.25)]

USE_COLOR = sys.stdout.isatty()
args = None
KEY_PART = {}


def color(code, text):
    return "\033[%sm%s\033[0m" % (code, text) if USE_COLOR else text
def bold(text):
    return color("1", text)
def title(text):
    print("\n" + color("1;36", "=" * 72))
    print(color("1;36", " " + text))
    print(color("1;36", "=" * 72))

def say(text):
    print(color("33", "  > " + text))
def pause(text="Enter para continuar..."):
    if not args.auto:
        input(color("2", "\n  [" + text + "]"))



def request(port, payload, timeout=10):
    buf = b""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
            sock.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            while not buf.endswith(b"\n"):
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
    except OSError:
        return None
    try:
        return json.loads(buf) if buf.strip() else None
    except ValueError:
        return None


def is_ok(reply):
    return bool(reply) and str(reply.get("status", "")).lower() == "ok"


def produce(key, value, acks="all", port=None):
    port = BASE_PORT if port is None else port
    for _ in range(3):
        reply = request(port, {"op": "produce", "topic": TOPIC, "key": key,
                               "value": value, "acks": acks}, timeout=20)
        if reply and reply.get("msg") == "not leader":
            port = BASE_PORT + int(reply["leader"])
            continue
        return reply, port
    return None, port


def describe(port=None):
    reply = request(BASE_PORT if port is None else port,
                    {"op": "topic_describe", "topic": TOPIC})
    if not is_ok(reply):
        return None
    parts = []
    for part in reply["partitions"]:
        part["replicas"] = [int(x) for x in str(part["replicas"]).split()]
        part["in_sync"] = [int(x) for x in str(part["in_sync"]).split()]
        parts.append(part)
    return parts


def show_state(port=None):
    parts = describe(port)
    if parts is None:
        print("  (no se pudo leer el estado del topico)")
        return None
    width = max([p["log_end"] for p in parts if p.get("available")] + [1])
    scale = min(1.0, 24.0 / width)
    print(bold("\n  Part  Lider  Replica  Sincronizada  Replicado  Fin del log   (# replicado, + sin replicar)"))
    for p in parts:
        if not p.get("available"):
            print("  %-5d %-6d %-8s %-13s %s" % (p["partition"], p["leader"],
                  " ".join(map(str, p["replicas"])), "?", color("31", "lider sin respuesta")))
            continue
        done = int(p["hw"] * scale)
        extra = int((p["log_end"] - p["hw"]) * scale)
        print("  %-5d %-6d %-8s %-13s %-10d %-12d %s%s" % (
            p["partition"], p["leader"], " ".join(map(str, p["replicas"])),
            " ".join(map(str, p["in_sync"])) or "-", p["hw"], p["log_end"],
            color("32", "#" * done), color("33", "+" * extra)))
    return parts


def wait_ports(up, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        states = []
        for rank in range(BROKERS):
            try:
                socket.create_connection(("127.0.0.1", BASE_PORT + rank), timeout=1).close()
                states.append(True)
            except OSError:
                states.append(False)
        if all(s == up for s in states):
            return True
        time.sleep(0.5)
    return False



def compra(rng_index):
    cliente = CLIENTES[rng_index % len(CLIENTES)]
    nombre, precio = PRODUCTOS[(rng_index * 3 + 1) % len(PRODUCTOS)]
    cantidad = 1 + rng_index % 3
    return cliente, "%s | %dx %s | $%.2f" % (cliente, cantidad, nombre, precio * cantidad)


def step_topic():
    title("1. La tienda crea su topico de pedidos")
    say("Topico '%s': 3 particiones, cada una copiada en 2 brokers (replicacion 2)." % TOPIC)
    reply = request(BASE_PORT, {"op": "topic_create", "topic": TOPIC,
                                "partitions": 3, "replication": 2})
    if is_ok(reply):
        print("  topico creado")
    else:
        print("  (el topico ya existia o fallo: %s)" % (reply or "sin respuesta"))
    time.sleep(1)
    show_state()
    say("Cada particion tiene un lider (recibe los pedidos) y una replica (guarda una copia).")
    pause()


def step_cajas():
    title("2. Tres cajas registran pedidos (acks=all: se confirma cuando esta replicado)")
    say("El cliente (la clave) decide la particion: los pedidos de un mismo cliente van juntos.")
    lock = threading.Lock()
    results = []

    def caja(numero):
        for i in range(6):
            cliente, texto = compra(numero * 7 + i)
            reply, _ = produce(cliente, texto, "all")
            with lock:
                if is_ok(reply):
                    part, offset = int(reply["partition"]), int(reply["offset"])
                    results.append((cliente, part, offset))
                    KEY_PART[cliente] = part
                    print("  caja %d  %-34s -> particion %d, offset %-3d" % (
                        numero, texto, part, offset))
                else:
                    print(color("31", "  caja %d  fallo: %s" % (numero, reply)))
            time.sleep(0.05 if args.auto else 0.25)

    cajas = [threading.Thread(target=caja, args=(n,)) for n in (1, 2, 3)]
    for t in cajas:
        t.start()
    for t in cajas:
        t.join()

    print(bold("\n  Particion por cliente:"))
    mapa = {}
    for cliente, part, _ in results:
        mapa.setdefault(cliente, set()).add(part)
    for cliente in sorted(mapa):
        mark = color("32", "siempre la misma") if len(mapa[cliente]) == 1 else color("31", "VARIAS")
        print("    %-6s -> particion %s  (%s)" % (cliente, sorted(mapa[cliente])[0], mark))
    show_state()
    say("'Replicado' sube hasta el fin del log: los consumidores solo ven lo replicado.")
    pause()


def step_hot():
    title("3. Hora pico: muchas cajas escriben a la vez para el mismo cliente")
    say("4 cajas x 10 pedidos del cliente 'ana' en paralelo, todos a la misma particion.")
    offsets, lock = [], threading.Lock()

    def caja():
        for i in range(10):
            reply, _ = produce("ana", "ana | pedido urgente %d | $9.99" % i, "1")
            if is_ok(reply):
                with lock:
                    offsets.append(int(reply["offset"]))

    cajas = [threading.Thread(target=caja) for _ in range(4)]
    for t in cajas:
        t.start()
    for t in cajas:
        t.join()
    offsets.sort()
    seguidos = offsets == list(range(offsets[0], offsets[0] + len(offsets))) if offsets else False
    print("  %d pedidos confirmados, offsets %s..%s" % (len(offsets), offsets[:1], offsets[-1:]))
    print("  offsets consecutivos, sin repetidos ni huecos: " +
          (color("32", "SI") if seguidos else color("31", "NO")))
    show_state()
    pause()


def step_consume():
    title("4. Consumo: el grupo 'facturacion' procesa los pedidos")
    if not args.consumer_cmd:
        say("(omitido: use --consumer-cmd \"<comando de consumo>\" para mostrar el consumo y el rebalanceo)")
        pause()
        return
    procs = []
    try:
        for i, cmd in enumerate(args.consumer_cmd, 1):
            say("Se une el consumidor %d: %s" % (i, cmd))
            procs.append(subprocess.Popen(shlex.split(cmd)))
            time.sleep(4)
            if i == 1:
                say("Llegan pedidos nuevos mientras consume...")
                for n in range(4):
                    cliente, texto = compra(50 + n)
                    produce(cliente, texto, "all")
                    time.sleep(0.5)
            else:
                say("Con un miembro nuevo el grupo se rebalancea: las particiones se reparten.")
        pause("Enter para quitar un consumidor (otro rebalanceo)")
        if len(procs) > 1:
            procs.pop().terminate()
            say("Salio un consumidor: sus particiones pasan a los que quedan.")
            time.sleep(4)
    finally:
        pause("Enter para cerrar los consumidores")
        for proc in procs:
            proc.terminate()
    pause()


def step_pause():
    title("5. Un broker se cae: los pedidos siguen entrando")
    parts = describe()
    if not parts:
        print("  no se pudo leer el estado")
        return
    part = next((p for p in parts if p["replicas"]), parts[0])
    leader, victim = part["leader"], part["replicas"][0]
    leader_port = BASE_PORT + leader
    say("Particion %d: lider = broker %d, replica = broker %d." % (part["partition"], leader, victim))
    say("Se pausa el broker %d (simula una caida)." % victim)
    reply = request(BASE_PORT + victim, {"op": "broker_pause", "id": victim})
    print("  broker pause %d -> %s" % (victim, "ok" if is_ok(reply) else reply))
    sin = request(BASE_PORT + victim, {"op": "topic_list"}, timeout=3)
    print("  el broker %d responde a los clientes: %s" % (
        victim, color("31", "NO (como un broker caido)") if sin is None else color("33", "si")))

    cliente = next((c for c, p in KEY_PART.items() if p == part["partition"]),
                   next((c for c in CLIENTES if produce_key_partition(c) == part["partition"]), "ana"))
    say("Una caja registra un pedido con acks=all mientras la replica esta caida...")
    started = time.time()
    reply, _ = produce(cliente, "%s | pedido con un broker caido | $20.00" % cliente, "all", leader_port)
    print("  %s tras %.1f s -> %s" % ("confirmado" if is_ok(reply) else "sin confirmar",
          time.time() - started, reply))
    say("El lider dejo de esperar a la replica caida (la saco de las sincronizadas):")
    show_state(leader_port)
    for n in range(3):
        produce(cliente, "%s | otro pedido %d | $5.00" % (cliente, n), "all", leader_port)
    say("Siguen entrando pedidos con el broker %d caido." % victim)
    pause("Enter para reanudar el broker %d" % victim)

    reply = request(BASE_PORT + victim, {"op": "broker_resume", "id": victim})
    print("  broker resume %d -> %s" % (victim, "ok" if is_ok(reply) else reply))
    say("La replica se pone al dia pidiendo al lider lo que se perdio...")
    deadline = time.time() + 30
    while time.time() < deadline:
        now = describe(leader_port)
        state = next((p for p in now or [] if p["partition"] == part["partition"]), None)
        if state and victim in state["in_sync"]:
            break
        print("  .", end="", flush=True)
        time.sleep(1)
    print()
    show_state(leader_port)
    say("La replica vuelve a estar sincronizada y no se perdio ningun pedido confirmado.")
    pause()


def produce_key_partition(cliente):
    """Particion a la que cae un cliente: se averigua produciendo una vez con acks=1."""
    reply, _ = produce(cliente, "%s | sondeo | $0.00" % cliente, "1")
    return int(reply["partition"]) if is_ok(reply) else -1


def step_restart():
    title("6. Apagado ordenado y reinicio: los datos se conservan")
    antes = {p["partition"]: p["log_end"] for p in describe() or []}
    say("Fin del log antes de apagar: %s" % antes)
    reply = request(BASE_PORT, {"op": "shutdown"})
    print("  shutdown -> %s" % ("ok" if is_ok(reply) else reply))
    wait_ports(False, 30)
    print(color("1;33", "\n  >>> Reinicie el cluster en la otra terminal:  mpirun -np %d ./brokerd" % BROKERS))
    pause("Enter cuando el cluster este arrancando")
    if not wait_ports(True, 60):
        print(color("31", "  el cluster no volvio a responder"))
        return
    time.sleep(2)
    despues = {p["partition"]: p["log_end"] for p in describe() or []}
    say("Fin del log despues de reiniciar: %s" % despues)
    print("  datos conservados: " + (color("32", "SI") if antes == despues and antes else color("31", "NO")))
    show_state()
    pause()


def main():
    global args
    parser = argparse.ArgumentParser(description="Demo de la tienda con el message broker")
    parser.add_argument("--auto", action="store_true", help="sin pausas entre pasos")
    parser.add_argument("--consumer-cmd", action="append", default=[],
                        help="comando de un consumidor (repetible)")
    parser.add_argument("--no-restart", action="store_true", help="omite el paso de reinicio")
    args = parser.parse_args()

    if not wait_ports(True, 5):
        sys.exit("No hay brokers escuchando en los puertos %d..%d. Arranque el cluster:\n"
                 "    mpirun -np %d ./brokerd" % (BASE_PORT, BASE_PORT + BROKERS - 1, BROKERS))
    print(bold("\nDEMO: tienda en linea sobre el message broker (%d brokers)" % BROKERS))
    step_topic()
    step_cajas()
    step_hot()
    # step_consume()
    step_pause()
    if not args.no_restart:
        step_restart()
    title("Fin de la demo")


if __name__ == "__main__":
    main()