"""Generate one ZeroMQ event per second for a local PULL consumer."""
import time
import zmq

with zmq.Context() as context, context.socket(zmq.PUSH) as publisher:
    publisher.bind("tcp://*:5555")
    while True:
        publisher.send_string("hello from zeromq")
        time.sleep(1)
