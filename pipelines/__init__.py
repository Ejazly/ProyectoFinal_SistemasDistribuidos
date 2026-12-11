"""Plantillas de pipeline. Una por modelo: lineal.py, mlp.py, cnn.py (las hace Persona 3).

INTERFAZ QUE DEBEN CUMPLIR LAS TRES (acordada en el Paso 0):

    def run(config: dict, data_dir: str, out_dir: str, seed: int,
            checkpoint_dir: str, report_progress) -> dict:
        '''
        config          hiperparámetros del trabajo (dict)
        data_dir        carpeta con objetos.csv y recortes.npy (solo lectura)
        out_dir         carpeta donde guardar el modelo (p. ej. out_dir/model.pt)
        seed            semilla; el nodo ya llamó a pipelines.utils.set_seeds(seed)
        checkpoint_dir  carpeta para checkpoints de este job_id; usar
                        pipelines.utils.save_checkpoint / load_checkpoint
        report_progress función report_progress(epoch, total_epochs, loss)
        Devuelve un dict con las métricas, p. ej. {"rmse": .., "r2": ..}.
        '''

El nodo escribe metrics.json y publica out_dir de forma atómica; el pipeline
no tiene que preocuparse por eso.
"""
