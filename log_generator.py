import time
import json
import random
import os
from datetime import datetime
from kafka import KafkaProducer

KAFKA_HOST = '192.168.80.146:9092'
IP_FILE = 'ip_pool.txt'
BLACKLIST_FILE = 'black_list.txt'
TOPIC_NAME = 'web-logs' 
LOG_HISTORY_FILE = 'sent_history.txt'

def load_ips(filename):
    if not os.path.exists(filename):
        return []
    with open(filename, 'r') as f:
        return [line.strip() for line in f.readlines() if line.strip()]

normal_ips = load_ips(IP_FILE)
blacklist_ips = load_ips(BLACKLIST_FILE) 

if not normal_ips:
    print(f"!!! LOI: File {IP_FILE} khong ton tai hoac rong!")
    exit()

if not blacklist_ips:
    print(f"Canh bao: File {BLACKLIST_FILE} rong, se chi ban IP thuong.")

status_codes = [200, 201, 404, 500, 403, 302]

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_HOST],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

if os.path.exists(LOG_HISTORY_FILE):
    os.remove(LOG_HISTORY_FILE)

print(f">>> Dang ban log vao topic '{TOPIC_NAME}'...")
print(">>> Nhan Ctrl+C de dung va xem tong ket.")

count = 0 
black_count = 0 

log_file = open(LOG_HISTORY_FILE, "a", encoding="utf-8")

try:
    while True:
        if blacklist_ips and random.random() < 1:
            selected_ip = random.choice(blacklist_ips)
            is_attack = True
            log_type = "BLACKLIST"
        else:
            selected_ip = random.choice(normal_ips)
            is_attack = False
            log_type = "NORMAL"


        current_time = datetime.utcnow()
        readable_time = current_time.strftime('%Y-%m-%d %H:%M:%S')
        
        data = {
            'ip': selected_ip,
            'status': random.choice(status_codes),
            'timestamp': readable_time
        }

        producer.send(TOPIC_NAME, value=data)
        
        log_line = f"[{readable_time}] [{log_type}] IP: {selected_ip} | Status: {data['status']}\n"
        log_file.write(log_line)
        log_file.flush()

        count += 1
        if is_attack: black_count += 1
        
       
        print(f"Total: {count} | Blacklist: {black_count}", end='\r')
        time.sleep(0.001) 

except KeyboardInterrupt:
    print("\n\n" + "="*30)
    print(f"DA DUNG CHUONG TRINH!")
    print(f"TONG SO: {count}")
    print(f"SO LOG BLACKLIST: {black_count}")
    print("="*30)
    producer.close()
    log_file.close()

