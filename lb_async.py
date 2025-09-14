import asyncio
from typing import List, Tuple
import sys

HOST = "127.0.0.1"
PORT = 2727

class Server:
    def __init__(self, host: str, port: int, is_available: bool):
        self.host = host
        self.port = port
        self.is_available = is_available

    def is_down(self) -> bool:
        if self.is_available:
            return False
        return True

    def fail(self):
        self.is_available = False

    def recover(self):
        self.is_available = True
    
    def __repr__(self):
        return f"Servidor en {self.host} con puerto {self.port}"

class Backend:
    def __init__(self, servers: List[Server]):
        self.servers = servers
        self.count = 0
        self.num_servers = len(servers)
    
    def __iter__(self):
        for server in self.servers:
            yield server
    
    def next(self) -> Server:
        """
        Return next server in round robin
        """
        next_index = self.count % self.num_servers 
        self.count += 1
        return self.servers[next_index]

    def choose(self) -> Tuple[str, int]:
        """
        Choose the next available server
        """
        first_server = self.next()
        s = first_server
        while s.is_down():
            s = self.next()
            if s == first_server:
                raise RuntimeError("All servers are down")
        return s.host, s.port

async def health_check(server: Server, timeout: int = 2) -> None:
    try:
        # Intenta abrir una conexión al servidor con un tiempo de espera, se podría hacer una llamada a una url determinada
        # como pone en el reto pero así es más fácil y viene integrado con asyncio
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(server.host, server.port),
            timeout=timeout
        )
        writer.close()
        await writer.wait_closed()
        if not server.is_available:
            print(f"El servidor {server} se ha recuperado.")
        server.recover()
    except (ConnectionRefusedError, asyncio.TimeoutError):
        if server.is_available:
            print(f"El servidor {server} ha fallado.")
        server.fail()
    except Exception as e:
        print(f"Error inesperado al hacer health check en {server}: {e}")
        if server.is_available:
            print(f"El servidor {server} ha fallado.")
        server.fail()

async def periodic_health_check(backend, interval) -> None:
    while True:
        tasks = [health_check(server) for server in backend]
        await asyncio.gather(*tasks)
        print(f"Health checks completados. Esperando {interval} segundos...")
        await asyncio.sleep(interval)

def message_complete(binary_string: bytes, is_response: bool = False) -> bool:
    if is_response:
        if b"</html>" in binary_string:
            return True
        return False
    else:
        if b"\r\n\r\n" in binary_string:
            return True
        return False

async def read_stream(reader: asyncio.StreamReader, buffer_size: int = 1024, is_response: bool = False) -> bytes:
    msg = b""
    while True:
        data = await reader.read(buffer_size)
        if not data:
            break
        msg += data
        if message_complete(msg, is_response):
            break
    return msg

async def handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, backend: Backend):
    client_address = writer.get_extra_info("peername")
    print(f"Conexión aceptada de {client_address}")
    
    backend_address = backend.choose()
    print("Backend:", backend_address)
    
    try:
        req = await read_stream(reader)
        
        backend_reader, backend_writer = await asyncio.open_connection(*backend_address)
        print("Conexión con backend exitosa")
        
        backend_writer.write(req)
        await backend_writer.drain()
        
        response = await read_stream(backend_reader, is_response=True)
        
        backend_writer.close()
        await backend_writer.wait_closed()
        
    except ConnectionRefusedError as e:
        print(f"No se ha podido conectar con el backend: {e}")
        response = b"HTTP/1.1 503 Service Unavailable\r\n\r\n"
    except Exception as e:
        print(f"Ocurrió un error en la conexión: {e}")
        response = b"HTTP/1.1 500 Internal Server Error\r\n\r\n"
        
    writer.write(response)
    await writer.drain()
    print(f"Respuesta del backend enviada a {client_address}")
    writer.close()
    await writer.wait_closed()

async def main(interval: float):
    servers = [
        Server("localhost", 8080, True),
        Server("localhost", 8081, True),
        Server("localhost", 8082, True)
    ]
    backend = Backend(servers)
    
    server = await asyncio.start_server(
        lambda r, w: handle_connection(r, w, backend), HOST, PORT
    )
    
    addr = server.sockets[0].getsockname()
    print(f"Balanceador escuchando en {addr}")
    
    health_check_task = asyncio.create_task(periodic_health_check(backend, interval))
    
    async with server:
        await asyncio.gather(server.serve_forever(), health_check_task)

if __name__ == "__main__":
    try:
        interval = float(sys.argv[1])
        asyncio.run(main(interval))
    except KeyboardInterrupt:
        print("\nServidor detenido por el usuario.")
    except IndexError:
        print("Se necesita un intervalo de tiempo entre health checks como argumento, debe ser un número")
    except Exception as e:
        print(f"Ocurrió un error inesperado: {e}")