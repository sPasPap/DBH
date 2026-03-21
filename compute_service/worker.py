import json
import os
import re
import socket
from pathlib import Path
from threading import Thread
from time import sleep
from subprocess import Popen, PIPE
import grpc
from zeroconf import Zeroconf

from compute_service.log.custom_logger import CustomLogger, Type
from compute_service.proto import grpc_calls_pb2_grpc, grpc_calls_pb2
import queue
from dotenv import load_dotenv


class Worker:
    def __init__(self):
        self.logger = CustomLogger(Type.CLIENT)
        env_path = Path(__file__).parent / "env" / "worker.env"
        load_dotenv(env_path)
        self.file_save_dir = os.getenv("FILE_SAVE_DIR")
        self.command_save_dir = os.getenv("COMMAND_SAVE_DIR")
        self.output_save_location = None
        self.ip = None
        self.port = None
        self.stub = None
        self.channel = None
        self.work_id = None
        self.progress_queue = queue.Queue()

    def find_server(self, delay: int) -> None:
        delay = delay | 10
        zero = Zeroconf()
        info = zero.get_service_info("_grpc._tcp.local.", "DBH_Server._grpc._tcp.local.")
        while True:
            info = zero.get_service_info("_grpc._tcp.local.", "DBH_Server._grpc._tcp.local.")
            if info is not None:
                break
            else:
                self.logger.info(f"Server not found trying again in {delay} seconds")
                sleep(delay)

        self.ip = socket.inet_ntoa(info.addresses[0])
        self.port = info.port
        self.logger.info(f"Found server at {self.ip}:{self.port}")
        zero.close()

    def register(self, delay: int) -> None:
        self.find_server(delay)
        self.channel = grpc.insecure_channel(self.ip + ":" + str(self.port))
        self.stub = grpc_calls_pb2_grpc.ServerServiceStub(self.channel)
        id_object = self.stub.RegisterClient(grpc_calls_pb2.RegisterRequest(ip=self.ip),
                                             metadata=(("client-id", self.ip),))
        self.logger.info(f"Worker successfully registered")

    def check_for_work(self) -> bool:
        if self.stub is not None:
            temp_obj = self.stub.ClientPollForWork(grpc_calls_pb2.RegisterRequest(ip=self.ip))
            if temp_obj.has_work:
                self.work_id = temp_obj.job_id
                return True
        return False

    def get_work_file(self) -> tuple[str, str, dict[str, str]]:
        if self.stub is None or self.work_id is None:
            self.logger.warning("No active job to download files for.")
            return "", "", {"": ""}

        os.makedirs(self.file_save_dir, exist_ok=True)

        command_file = None
        file_path = None

        def ack_generator() -> grpc_calls_pb2.FileTransferAck:
            yield grpc_calls_pb2.FileTransferAck(
                job_id=self.work_id,
                received_offset=0,
                success=True
            )
            while True:
                ack = ack_queue.get()
                if ack is None:
                    break
                yield ack

        ack_queue = queue.Queue()

        response_stream = self.stub.SendJobFile(ack_generator())
        preset_meta_data = {}
        file_handle = None
        try:
            for msg in response_stream:
                if msg.error_message:
                    self.logger.error(f"Server error: {msg.error_message}")
                    break

                if msg.HasField("control"):
                    command = msg.control.command
                    command = json.loads(command)
                    command_file = os.path.join(self.command_save_dir, msg.control.file_name)
                    with open(command_file, "w") as command_file_handle:
                        json.dump(command, command_file_handle)
                    preset_meta_data["preset_name"] = command.get("PresetList", "Default")[0]["PresetName"]
                    preset_meta_data["preset_file_extension"] = command.get("PresetList", "Default")[0]["FileFormat"]

                elif msg.HasField("chunk"):
                    chunk = msg.chunk
                    if file_handle is None and chunk.file_name:
                        file_path = os.path.join(self.file_save_dir, chunk.file_name)
                        file_handle = open(file_path, "wb")

                    if chunk.eof:
                        ack_queue.put(grpc_calls_pb2.FileTransferAck(
                            job_id=self.work_id,
                            received_offset=chunk.offset,
                            success=True
                        ))
                        break

                    if file_handle is not None:
                        file_handle.write(chunk.data)

                    ack_queue.put(grpc_calls_pb2.FileTransferAck(
                        job_id=self.work_id,
                        received_offset=chunk.offset + len(chunk.data),
                        success=True
                    ))
        finally:
            if file_handle is not None:
                file_handle.close()
            ack_queue.put(None)

        if file_path:
            self.logger.info(f"File saved to: {file_path}")
        return command_file, file_path, preset_meta_data

    def compute(self):
        command, file_path, preset_meta_data = self.get_work_file()
        if not command or not file_path:
            self.logger.error("Failed to get command or file for computation.")
            return
        self.output_save_location = (os.path.splitext(file_path)[0]
                                     + preset_meta_data["preset_file_extension"].
                                     replace("av_", "."))
        self.logger.info(f"Executing command: {command} on file: {file_path}")
        process = Popen(
            ["HandBrakeCLI",
             "--preset-import-file", command,
             "-Z", preset_meta_data["preset_name"],
             "-i", file_path,
             "-o",
             self.output_save_location],
            stderr=PIPE,
            text=False)
        line_buffer = b""
        while True:
            char = process.stderr.read(1)
            if not char:
                break
            if char == b"\r" or char == b"\n":
                line = line_buffer.decode("utf-8", errors="replace")
                if "Encoding:" in line:
                    match = re.search(r"(\d+\.\d+)\s*%", line)
                    if match:
                        percent = float(match.group(1))
                        self.progress_queue.put(percent)
                line_buffer = b""
            else:
                line_buffer += char

        process.wait()
        self.progress_queue.put("DONE")

    def send_computed_file(self):
        with open(self.output_save_location, "rb") as f:
            file_name = os.path.basename(self.output_save_location)
            offset = 0
            chunk_size = 1024 * 1024
            while True:
                data = f.read(chunk_size)
                if data:
                    yield grpc_calls_pb2.FileMessage(job_id=self.work_id, ip=self.ip,
                                                     chunk=grpc_calls_pb2.FileChunk(file_name=file_name, offset=offset,
                                                                                    data=data, eof=False))
                if not data:
                    yield grpc_calls_pb2.FileMessage(job_id=self.work_id, ip=self.ip,
                                                     chunk=grpc_calls_pb2.FileChunk(file_name=file_name, offset=offset,
                                                                                    data=b"", eof=True))
                    break
                offset += len(data)

    def work_loop(self, poll_interval=30):
        try:
            while True:
                if self.check_for_work():
                    output = None
                    thread = Thread(target=self.compute, )
                    thread.start()
                    self.read_console_output()
                    thread.join(poll_interval)
                    output = self.stub.DownloadResult(self.send_computed_file())
                else:
                    self.logger.info(f"No work assigned. Checking again in {poll_interval} seconds.")
                    sleep(poll_interval)
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.UNAVAILABLE:
                self.reconnect(5)
            else:
                self.logger.error(f"Error: {e.code()} {e.details()}")
                raise


    def reconnect(self, delay: int):
        self.logger.info("Attempting to reconnect to server...")
        self.find_server(delay)
        self.channel = grpc.insecure_channel(self.ip + ":" + str(self.port))
        self.stub = grpc_calls_pb2_grpc.ServerServiceStub(self.channel)
        self.logger.info("Reconnected to server.")

    def read_console_output(self):  # TODO make it write to log and send to server instead of printing
        while True:
            msg = self.progress_queue.get()
            if msg == "DONE":
                print("Done!")
                return

            else:
                print(f"\rProgress: {msg:.2f}%", end="", flush=True)


if __name__ == "__main__":
    client = Worker()
    client.register(5)
    client.work_loop()
