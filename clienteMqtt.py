import asyncio
import ssl
import logging
import os
import aiomqtt
import signal                                                           # Para capturar ctrl-c / señales del sistema
import sys

logging.basicConfig(                                                    # Formato del log. a mostrar
    format='%(asctime)s - [%(taskName)s] - %(levelname)s:%(message)s',  # Hora, corrutina, nivel, mensaje
    level=logging.INFO,                                                 # Defino nivel de prioridad a INFO
    datefmt='%d/%m/%Y %H:%M:%S %z'
)

def manejar_cierre(sig, frame):                                         # Función para capturar ctrl-c / cierre
    print("Excepción capturada.", flush=True)
    sys.exit(0)

class EstadoContador:                                                   # Clase para no usar "valor" como var. global
    def __init__(self):
        self.valor = 0

# FUNCIONES ASÍNCRONAS
async def manejar_mensajes_topico1(topic, message):
    logging.info(f"Mensaje recibido en {topic}: {message.decode('utf-8')}")

async def manejar_mensajes_topico2(topic, message):
    logging.info(f"Mensaje recibido en {topic}: {message.decode('utf-8')}")

async def incrementar_contador(estado):                                 # Timer 3 seg.
    while True:
        await asyncio.sleep(3)
        estado.valor += 1
        logging.info(f"Contador incrementado a: {estado.valor}")

async def publicar_estado_contador(client, topic, estado):
    while True:
        await asyncio.sleep(5)
        payload = str(estado.valor)                                     # Estado del cont. a string
        await client.publish(topic, payload=payload)                    # Envío el número al broker
        logging.info(f"Estado del contador publicado en {topic}: {payload}")

async def main():
    servidor = os.environ.get('SERVIDOR')                               # Levanto las variables del .env
    topico1 = os.environ.get('TOPICO1')
    topico2 = os.environ.get('TOPICO2')
    topico_publish = os.environ.get('TOPICO_PUBLISH')

    if not all([servidor, topico1, topico2, topico_publish]):           # Error si el .env está incompleto
        logging.error("Faltan variables en el .env")
        return

    tls_context = ssl.create_default_context()                          # TLS para comunicación cifrada (MQTTS)

    estado_contador = EstadoContador()                                  # Instancia no global del contador

    async with aiomqtt.Client(                                          # Creo el cliente mqtt
        servidor,
        port=8883,                                                      # Puerto 8883 para comunicación cifrada
        tls_context=tls_context,
    ) as client:
        await client.subscribe(topico1)                                 # Me suscribo a los dos topics
        await client.subscribe(topico2)
        logging.info(f"Suscrito a: {topico1}, {topico2}")

        # Arranco las corrutinas (loops independientes en paralelo)
        asyncio.create_task(incrementar_contador(estado_contador), name="task-contador")
        asyncio.create_task(publicar_estado_contador(client, topico_publish, estado_contador), name="task-publicador")

        # Escucho mensajes del broker y los despacho según tópico
        async for message in client.messages:
            if message.topic.matches(topico1):                          # Si el mensaje pertenece al tópico 1...
                asyncio.create_task(
                    manejar_mensajes_topico1(message.topic.value, message.payload),
                    name=f"task-rx-{topico1}"
                )
            elif message.topic.matches(topico2):
                asyncio.create_task(
                    manejar_mensajes_topico2(message.topic.value, message.payload),
                    name=f"task-rx-{topico2}"
                )

if __name__ == "__main__":
    # PARA CAPTURAR LAS SEÑALES ANTES DE QUE MUERA EL CONTENEDOR
    signal.signal(signal.SIGINT, manejar_cierre)    # Señal enviada al presionar Ctrl+C (interrupción del usuario)
    signal.signal(signal.SIGTERM, manejar_cierre)   # Señal de terminación enviada por el sistema o Docker

    try:
        asyncio.run(main())
    except Exception as e:
        print(f"Error inesperado: {e}", flush=True)