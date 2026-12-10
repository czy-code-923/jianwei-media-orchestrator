import threading
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import unittest
from unittest.mock import patch
from orchestrator import network_pool


class SharedTransportTests(unittest.TestCase):
    def test_changing_threads_reuse_tcp_without_carrying_account_cookies(self):
        seen=[];clients=[]
        class Handler(BaseHTTPRequestHandler):
            protocol_version='HTTP/1.1'
            def log_message(self,*args):pass
            def do_GET(self):
                seen.append((self.client_address[1],self.headers.get('Cookie'),self.headers.get('Authorization')))
                self.send_response(200);self.send_header('Content-Length','1');self.send_header('Set-Cookie','secret=do-not-carry');self.end_headers();self.wfile.write(b'x')
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
        serving=threading.Thread(target=server.serve_forever,daemon=True);serving.start()
        try:
            with patch.object(network_pool,'_local',threading.local()),patch.object(network_pool,'_transports',{}),patch.object(network_pool,'_clients',[]):
                def call(headers):
                    with network_pool.provider_client() as client:
                        clients.append(client)
                        assert client.get('http://127.0.0.1:'+str(server.server_port),headers=headers).content==b'x'
                first=threading.Thread(target=call,args=({'Cookie':'account=A'},));first.start();first.join(5)
                second=threading.Thread(target=call,args=({},));second.start();second.join(5)
                self.assertFalse(first.is_alive() or second.is_alive())
                self.assertEqual(len(clients),2);self.assertIsNot(clients[0],clients[1])
                self.assertEqual(seen[0][0],seen[1][0],'TCP connection must survive a request-worker change')
                self.assertEqual(seen[0][1],'account=A');self.assertIsNone(seen[1][1]);self.assertIsNone(seen[1][2])
                self.assertTrue(all(not client.cookies for client in clients))
                network_pool.close()
        finally:server.shutdown();server.server_close();serving.join(2)
