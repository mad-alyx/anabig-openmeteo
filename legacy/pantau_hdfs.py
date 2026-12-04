import time
from hdfs import InsecureClient

client = InsecureClient("http://localhost:9870", user="root")

while True:
    cuaca = len(client.list("/data/cuaca"))
    udara = len(client.list("/data/kualitas_udara"))
    print(f"[{time.strftime('%H:%M:%S')}] file cuaca: {cuaca} | file udara: {udara}")
    time.sleep(10)