# Distributed HandBrake (DBH)

> **Disclaimer**
>
>
> **Distributed HandBrake (DBH) is intended for use only within a private and trusted network environment.**  
> Running this software on public networks or exposing it to the internet is **strongly discouraged**.
>
> **DBH is still heavily WIP** there are still bugs that need to be tackled so always make back ups from your files
> before you run the program.
----------

## What is Distributed HandBrake (DBH)?

**Distributed Handbrake (DBH)** is a system designed to distribute video encoding workloads across multiple machines in
a network. Instead of encoding videos on a single computer.

DBH typically works by separating the system into two main roles:

- **Coordinator / Server** – manages the encoding queue, distributes tasks, and tracks progress.

- **Workers / Nodes** – receive encoding jobs from the coordinator and perform the actual video encoding using
  HandBrake.

----------

## How It Works

1. A video encoding job is added to the DBH queue.

2. Worker nodes in the network request tasks from the coordinator.

3. The coordinator sends a file plus the HandBrake **Preset**

4. The worker encodes the file using the preset

5. The worker sends the finished file back

   **Presets are acquired by the GUI variant of HandBrake by exporting them to JSON**

----------

## Typical Use Cases

DBH is commonly used in environments such as:

- **Encoding Large personal video libraries**

----------

## Requirements

A typical DBH setup requires:

- A machine as the server and one or multiple worker machines

- **HandBrake CLI** installed on worker nodes

- Network connectivity between coordinator and workers

- Shared or accessible storage for input/output files

----------

## Installation

1. Clone the repository: **git clone**
2. Install dependencies: **pip install -r requirements.txt** or create a virtual environment and install the
   dependencies there
3. Configure the **.env file** for the worker example is provided in **.env.example**(must be named **worker.env**)

## Starting DBH

Run the Server: **python -m compute_service.server**

Run the Worker: **python -m compute_service.worker**

Add jobs to the queue on the cli of the Server in this format:

**add** preset file output

Example:**add "Fast 1080p30" /path/to/input/file.mp4 /path/to/outputdir/**

**Note:** add "" around paths with spaces in them

## Important Notes

- DBH assumes **trusted machines** within the network.

- It should **not be exposed to the internet**.

- Always verify file paths and storage permissions across all worker nodes.

## Used Technologies

- Python 3.10+
- HandBrake CLI
- GRPC and Protobuf for communication between the server and workers

## TODO

- Containerization -> for easier deployment and ship with HandBrake CLI pre installed
- GUI or Rest API for Website interface
- Actual logging
- More robust Error handling and disconnect handling
- Periodic cleans of the worker storage to prevent filling up the disk
- Better handling of failed jobs (currently they just get lost and the user has to manually re add them)
