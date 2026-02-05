class BufferModule:
    def __init__(self, buffer_size=1000):
        self.buffer = []
        self.max_size = buffer_size

    def add_to_buffer(self, message):
        if len(self.buffer) < self.max_size:
            self.buffer.append(message)
        else:
            print("Буфер заполнен!")

    def flush_buffer(self):
        temp_buffer = list(self.buffer)
        self.buffer.clear()
        return temp_buffer

    def is_full(self):
        return len(self.buffer) >= self.max_size