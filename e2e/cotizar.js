// Cotiza por gRPC como lo hará Ventas: con la cuenta svc-ventas y dentro de sv-internal (06 T10). Lo lanza
// flujo_test.go. PEDIDOS: lista de CotizarRequest en JSON. Escribe una lista con { estado, error, respuesta }.
import grpc from 'k6/net/grpc';
import http from 'k6/http';

const cliente = new grpc.Client();
cliente.load(['/proto'], 'sv/precios/v1/precios.proto');

export default function () {
  const r = http.post(__ENV.TOKEN_URL, {
    grant_type: 'client_credentials', client_id: 'svc-ventas', client_secret: __ENV.SV_IDP_CLIENT_VENTAS_SECRET,
  });
  if (r.status !== 200) throw new Error(`token de svc-ventas: ${r.status}`);
  const metadata = { authorization: `Bearer ${r.json('access_token')}` };
  cliente.connect(__ENV.DESTINO, { plaintext: true });
  console.log(JSON.stringify(JSON.parse(__ENV.PEDIDOS).map((p) => {
    const x = cliente.invoke('sv.precios.v1.MotorPreciosService/Cotizar', p, { metadata, timeout: '5s' });
    return { estado: x.status, error: x.error ? x.error.message : '', respuesta: x.message };
  })));
  cliente.close();
}
