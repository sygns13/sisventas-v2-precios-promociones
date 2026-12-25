// PRE-NF1: 1 000 cotizaciones/s de 50 líneas con 5 promociones, con el servicio limitado a 1 vCPU.
// Uso: task carga (siembra la empresa de carga/datos.sql y la borra al terminar).
import grpc from 'k6/net/grpc';
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const TASA = Number(__ENV.TASA || 1000);
const LINEAS = 50;

export const options = {
  scenarios: {
    cotizar: {
      executor: 'constant-arrival-rate', rate: TASA, timeUnit: '1s', duration: __ENV.DURACION || '30s',
      startTime: '5s', preAllocatedVUs: 100, maxVUs: 300, exec: 'cotizar',
    },
    // Abre las conexiones y llena la caché: no cuenta para los umbrales.
    calentar: { executor: 'constant-arrival-rate', rate: 200, timeUnit: '1s', duration: '4s', preAllocatedVUs: 100, exec: 'cotizar' },
  },
  thresholds: {
    'grpc_req_duration{scenario:cotizar}': ['p(95)<20'],
    'checks{scenario:cotizar}': ['rate==1'],
    // Si el servicio no da abasto, k6 descarta iteraciones.
    dropped_iterations: ['count==0'],
  },
};

const cliente = new grpc.Client();
cliente.load(['/proto'], 'sv/precios/v1/precios.proto');
let conectado = false;

export function setup() {
  const r = http.post(__ENV.TOKEN_URL, {
    grant_type: 'client_credentials', client_id: 'svc-ventas', client_secret: __ENV.SV_IDP_CLIENT_VENTAS_SECRET,
  });
  if (r.status !== 200) throw new Error(`token: ${r.status}`);
  return r.json('access_token');
}

const id = (clase, n) => `00000000-0000-7000-800${clase}-${n.toString(16).padStart(12, '0')}`;

export function cotizar(token) {
  if (!conectado) {
    cliente.connect(__ENV.DESTINO, { plaintext: true });
    conectado = true;
  }
  const n = exec.scenario.iterationInTest;
  const lineas = [];
  for (let l = 1; l <= LINEAS; l++) {
    // Las 20 primeras son las de las promociones; el resto cambia en cada pedido.
    const p = l <= 20 ? l : 20 + ((n * 37 + l * 191) % 9900);
    lineas.push({ linea_id: `${l}`, producto_id: id('a', p), producto_unidad_id: id('b', p), cantidad: '2.5' });
  }
  const r = cliente.invoke('sv.precios.v1.MotorPreciosService/Cotizar', {
    tenant_id: __ENV.TENANT, establecimiento_id: id('e', 1), fecha: __ENV.FECHA, roles_usuario: ['vendedor'], lineas,
  }, { metadata: { authorization: `Bearer ${token}` }, timeout: '2s' });
  check(r, { 'cotizada con sus líneas': (x) => x.status === grpc.StatusOK && x.message.lineas.length === LINEAS });
}
