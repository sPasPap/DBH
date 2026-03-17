import itertools
import os
import traceback

import grpc

from compute_service.log.custom_logger import CustomLogger, Type
from compute_service.models.client import Client
from compute_service.proto import grpc_calls_pb2_grpc, grpc_calls_pb2
from zeroconf import Zeroconf, ServiceInfo
import socket

import threading
from concurrent import futures
from queue import Queue
from compute_service.models.work import Work
import shlex


class Server(grpc_calls_pb2_grpc.ServerServiceServicer):
    def __init__(self, chunk_size: int):
        self.logger = CustomLogger(Type.SERVER)
        self.chunk_size = chunk_size | (1024 * 1024)  # default to 1MB if not set
        self.work_id_counter: int = 0
        self.client_id_counter: int = 0
        self.simultaneous_grpc_calls: int = 0
        self.server: grpc.Server = None
        self.ip_work_dict: dict[str, Work] = {}
        self.lock: threading.Lock = threading.Lock()
        self.work_queue: Queue[Work] = Queue()
        self.zeroconf: Zeroconf = None
        self.mdns_info: ServiceInfo = None
        self.ip_client_dict: dict[str, Client] = {}

    def start_dbh(self, port: int, simultaneous_grpc_calls: int) -> grpc.Server:
        if self.server is not None:
            self.logger.info("Cant create server, server is already running.")
            return self.server

        self.simultaneous_grpc_calls = simultaneous_grpc_calls
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=simultaneous_grpc_calls))
        grpc_calls_pb2_grpc.add_ServerServiceServicer_to_server(
            self, self.server)
        self.logger.info(f"Starting server on port {port} with max {simultaneous_grpc_calls} simultaneous calls.")
        self.server.add_insecure_port(f"[::]:{port}")

        self.start_service_announcement(port)  # start DNS-SD service announcement in a separate thread
        self.server.start()
        self.logger.info(f"Server started on port {port}.")

        return self.server

    def stop_dbh(self) -> None:
        if self.server is not None:
            self.server.stop(5)
            self.stop_service_announcement()
            self.logger.info(f"Server stopped.")

    def start_service_announcement(self, port: int) -> None:
        self.mdns_info = ServiceInfo("_grpc._tcp.local.",
                                     "DBH_Server._grpc._tcp.local.",
                                     addresses=[socket.inet_aton(socket.gethostbyname(socket.gethostname()))],
                                     port=port,
                                     server="DBH_Server.local.")
        self.zeroconf = Zeroconf()
        self.zeroconf.register_service(self.mdns_info)
        self.logger.info("Service announced via MDNS.")

    def stop_service_announcement(self) -> None:
        if self.zeroconf is not None and self.mdns_info is not None:
            self.zeroconf.unregister_service(self.mdns_info)
            self.zeroconf.close()
            self.logger.info("Service announcement stopped.")

    def create_work(self, work_preset: str, payload: str, result_location: str) -> bool:  # payload -> file path of film
        if not os.path.isfile(work_preset):
            self.logger.warning(f"Preset-File not found: {work_preset}")
            return False
        if not os.path.isfile(payload):
            self.logger.warning(f"Payload-File not found: {payload}")
            return False
        if not os.path.isdir(result_location):
            self.logger.warning(f"Output-dir not found: {result_location}")
            return False

        with self.lock:
            self.work_id_counter += 1
            file_name = os.path.basename(payload)
            work = Work(self.work_id_counter, work_preset, payload, file_name, result_location)
            self.work_queue.put(work)
            self.logger.info(f"Work #{self.work_id_counter} added: {file_name}")
            return True

    ###############
    # GRPC Service Methods
    ###############

    def RegisterClient(self, request, context):
        new_client = Client(request.ip)
        metadata = dict(context.invocation_metadata())
        print(f"Registering client with IP: {metadata.get("client-id")}")
        with self.lock:
            self.ip_client_dict[request.ip] = new_client
        return grpc_calls_pb2.RegisterResponse(registered=True)

    def ClientPollForWork(self, request, context):
        with self.lock:
            ip = request.ip.strip()
            if ip not in self.ip_client_dict or self.work_queue.qsize() == 0:
                return grpc_calls_pb2.JobAssignment(has_work=False)
            work = self.work_queue.get()
            self.ip_work_dict[ip] = work
            return grpc_calls_pb2.JobAssignment(has_work=True, job_id=work.work_id)

    def SendJobFile(self, request_iterator, context):  # TODO use offset to allow resuming interrupted transfers
        first_ack = next(request_iterator)
        job_id = first_ack.job_id

        work = None
        with self.lock:
            for ip, w in self.ip_work_dict.items():
                if w.work_id == job_id:
                    work = w
                    break

        if work is None:
            yield grpc_calls_pb2.FileMessage(
                job_id=job_id,
                ip="server",
                error_message=f"No work found for job_id {job_id}"
            )
            return

        file_path = work.payload

        if not os.path.isfile(file_path) or not os.path.isfile(work.work_preset):
            yield grpc_calls_pb2.FileMessage(
                job_id=job_id,
                ip="server",
                error_message=f"File or command not found: {file_path} , {work.work_preset}"
            )
            return
        with open(work.work_preset, "r", encoding="utf-8") as f:
            json_string = f.read()
        # Send the command as a ControlMessage first
        yield grpc_calls_pb2.FileMessage(
            job_id=job_id,
            ip="server",
            control=grpc_calls_pb2.ControlMessage(file_name=work.work_preset_file_name, command=json_string)
        )

        file_name = os.path.basename(file_path)
        offset = 0
        with open(file_path, "rb") as f:
            while True:
                data = f.read(self.chunk_size)
                if not data:
                    # Send final chunk with eof=True
                    yield grpc_calls_pb2.FileMessage(
                        job_id=job_id,
                        ip="server",
                        chunk=grpc_calls_pb2.FileChunk(
                            file_name=file_name,
                            offset=offset,
                            data=b"",
                            eof=True
                        )
                    )
                    break

                yield grpc_calls_pb2.FileMessage(
                    job_id=job_id,
                    ip="server",
                    chunk=grpc_calls_pb2.FileChunk(
                        file_name=file_name,
                        offset=offset,
                        data=data,
                        eof=False
                    )
                )
                offset += len(data)

        print(f"Finished sending file '{file_name}' for job {job_id}.")

    def DownloadResult(self, request_iterator, context):  # TODO use offset to allow resuming interrupted transfers
        first_message = next(request_iterator)

        job_id = first_message.job_id
        worker_ip = first_message.ip

        with self.lock:
            if worker_ip not in self.ip_client_dict or worker_ip not in self.ip_work_dict:
                yield grpc_calls_pb2.FileTransferAck(
                    job_id=job_id,
                    received_offset=0,
                    success=False,
                    error_message=f"No work found for worker IP {worker_ip}"
                )
                return
            work = self.ip_work_dict[worker_ip]
        os.makedirs(work.result, exist_ok=True)

        file_path = None
        file_handle = None
        try:
            messages = itertools.chain([first_message], request_iterator)
            for msg in messages:
                if msg.error_message:
                    print(f"Error from client {worker_ip} for job {job_id}: {msg.error_message}")
                    yield grpc_calls_pb2.FileTransferAck(
                        job_id=job_id,
                        received_offset=0,
                        success=False,
                        error_message=msg.error_message
                    )
                    return

                if msg.HasField("chunk"):
                    chunk = msg.chunk

                    if file_handle is None and chunk.file_name:
                        file_path = os.path.join(work.result, chunk.file_name)
                        file_handle = open(file_path, "wb")

                    if chunk.data and file_handle is not None:
                        file_handle.write(chunk.data)

                    if chunk.eof:
                        yield grpc_calls_pb2.FileTransferAck(
                            job_id=job_id,
                            received_offset=chunk.offset,
                            success=True
                        )
                        break
        finally:
            if file_handle is not None:
                file_handle.close()

        with self.lock:
            work.status = "completed"
            work.result = file_path
            if worker_ip in self.ip_work_dict:
                del self.ip_work_dict[worker_ip]


if __name__ == "__main__":
    server = Server(1024 * 1024)
    server.start_dbh(8000, 10)
    try:
        while True:
            cmd = input(">>> ").strip()
            if cmd == "quit":
                server.stop_dbh()
                break
            elif cmd.startswith("add "):
                # Example: add /path/preset.json /path/file.mkv /path/output
                # or with spaces: add "/path/preset with spaces.json" "/path/file with spaces.mkv" "/path/output with spaces"
                parts = shlex.split(cmd)
                if len(parts) == 4:
                    if not server.create_work(parts[1], parts[2], parts[3]):
                        print(
                            "Failed to add work. Check file paths and output directory. tip: use quotes if paths contain spaces")
                    else:
                        print("Work added.")
                else:
                    print("Format: add <preset> <file> <output> tip: use quotes if paths contain spaces")
            elif cmd == "status":
                print(f"Queue: {server.work_queue.qsize()}, Clients: {len(server.ip_client_dict)}")
            else:
                print("Command: add <preset> <file> <output> | status | quit")
    except KeyboardInterrupt:
        server.stop_dbh()
