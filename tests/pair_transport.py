"""Private transport for sandboxes that allow socketpair but prohibit bind."""
import array
import os
import socket
import time


class PairSocket(socket.socket):
    def __init__(self, *, fileno):
        super().__init__(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=fileno)

    def recv(self, count):
        return self.recvmsg(count)[0]

    def send(self, data):
        return self.sendmsg([data])

    def sendall(self, data):
        timeout = self.gettimeout()
        deadline = time.monotonic() + timeout
        pending = memoryview(data)
        try:
            while pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('socketpair send deadline')
                self.settimeout(remaining)
                sent = self.send(pending)
                if not sent:
                    raise OSError('socketpair is closed')
                pending = pending[sent:]
        finally:
            self.settimeout(timeout)


class PairListener(PairSocket):
    def getsockname(self):
        return ""

    def listen(self, backlog):
        pass  # The controller opens each connection using socketpair().

    def accept(self):
        descriptors = array.array('i')
        payload, ancillary, _, _ = self.recvmsg(1, socket.CMSG_SPACE(descriptors.itemsize))
        if not payload:
            raise OSError('test controller closed')
        descriptors.frombytes(ancillary[0][2])
        fd, = descriptors
        os.set_inheritable(fd, False)
        return PairSocket(fileno=fd), None


def new_connection(control):
    client, server = socket.socketpair()
    with server:
        control.sendmsg([b'c'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', [server.fileno()]))])
    return PairSocket(fileno=client.detach())
