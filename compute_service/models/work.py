import os


class Work:
    def __init__(self, work_id: int, work_preset: str, payload: str, file_name: str, result_location: str):
        self.work_id = work_id
        self.work_preset_file_name = os.path.basename(work_preset)
        self.work_preset = work_preset
        self.payload = payload
        self.status = "open"  # open, in_progress, completed, failed
        self.result = result_location
        self.file_name = file_name
