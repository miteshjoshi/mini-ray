"""Cross-language probe: decode stdin frames in Python and encode them on stdout."""
import sys
from mini_ray_worker.protocol import read_frame, write_frame

while True:
    message = read_frame(sys.stdin.buffer)
    if message is None:
        break
    write_frame(sys.stdout.buffer, message)
sys.stdout.buffer.flush()
