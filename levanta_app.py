import multiprocessing
import time

#Archivos del proyecto
from pathlib import Path

BASE = Path(__file__).resolve().parent

#Codigos de la app
PRODUCTOR = BASE / "productor.py"
OLTP = BASE / "consumidor_OLTP.py"
OLAP = BASE / "consumidor_OLAP.py"


def run_script(path_script):
    """
    Ejecuta un archivo .py como un proceso independiente.
    Cada proceso tiene su propio kernel
    """
    import subprocess
    return subprocess.Popen(["python", str(path_script)])


if __name__ == "__main__":
    print("===== INICIANDO PIPELINE =====")

    #Lanzamos los codigos de nuestra app en paralelo
    p_prod = run_script(PRODUCTOR)
    p_oltp = run_script(OLTP)
    p_olap = run_script(OLAP)

    print("\nProcesos iniciados:")
    print(f"  Productor PID: {p_prod.pid}")
    print(f"  OLTP PID:      {p_oltp.pid}")
    print(f"  OLAP PID:      {p_olap.pid}")

    print("\nPipeline ejecutándose...\n")

    #Esperar a que productor termine
    p_prod.wait()
    print("El productor terminó (stream finalizado).")

    #LE damos tiempo a OLTP y OLAP para flush final
    time.sleep(5)

    print("Terminando consumidores...")

    for proc in [p_oltp, p_olap]:
        try:
            proc.terminate()
        except Exception as e:
            print("No se pudo finalizar un proceso:", e)

    print("\n===== PIPELINE COMPLETADO =====")
