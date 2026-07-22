#Pseudo codigo
# 1. leer archivo .csv
# 2. Extraer el resumen
# 3. Guardar el resumen en formato .csv

import pandas as pd
import logging

from etl_utils import read_raw_data, save_processed_data

def main(): #funcion principal
    # Basic configuration for logging
    log_fmt = '%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s' #Hora de ejecucion, nombre de la funcion, nivel(adv, aviso etc)
    logging.captureWarnings(True)
    logging.basicConfig(
        level=logging.INFO, 
        format=log_fmt,
        filename='data/logs/etl_llamadas.log')
    
    
    filename = 'llamadas123_julio_2022.csv'
    # leer archivo
    data = read_raw_data(filename)
    # extraer resumen
    df_resumen = get_summary(data)
    # guarde el resumen
    save_processed_data(
        df_resumen,
        filename,
        prefix='resumen_',
        destination_table="espbigdataeseit2022.llamadas_123",
    )

    logging.info('DONE!!!')

def get_summary(data):
    dict_resumen = dict()

    for col in data.columns:
        valores_unicos = data[col].unique()
        n_valores = len(valores_unicos)
 
        dict_resumen[col]= n_valores

    df_resume = pd.DataFrame.from_dict(dict_resumen, orient='index')
    df_resume.rename({0: 'Count'}, axis=1, inplace=True) #axis=1 es para qiue pandas se mueva por columnas no por filas

    return df_resume

if __name__== '__main__':
    main()