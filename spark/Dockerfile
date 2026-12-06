FROM spark:3.5.9-python3
USER root
RUN pip3 install --no-cache-dir "numpy<2" || pip3 install --no-cache-dir --break-system-packages "numpy<2"
USER spark