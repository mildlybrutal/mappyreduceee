#!/bin/bash

rm -f mr-out-* mr-[0-9]-* mr-[0-9][0-9]-*
rm -f /var/tmp/mapreduce-coordinator

./coordinator input/pg-frankenstein.txt input/pg-dorian_gray.txt input/pg-sherlock_holmes.txt &
COORD_PID=$!

sleep 1

./worker wc.so &
W1_PID=$!
./worker wc.so &
W2_PID=$!
./worker wc.so &

echo "Workers started. Killing worker 1 (PID $W1_PID) in 2 seconds..."
sleep 2
kill $W1_PID
echo "Worker 1 killed. Watchdog should reassign its tasks within 10 seconds."

wait $COORD_PID

echo "--- Top 20 words ---"
cat mr-out-* | sort -k2 -rn | head -20
