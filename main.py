import pandas as pd
from dotenv import load_dotenv
from utils.woocommerce_api import WooCommerceAPI

def main():


    # Cargar las variables de entorno desde el archivo .env
    load_dotenv()
    
    # Crear una instancia de WooCommerceAPI
    wc_api = WooCommerceAPI()
        
    # Llamar al método extract_woocommerce en la instancia
    wc_api.extract_woocommerce()

if __name__ == "__main__":
    main()
