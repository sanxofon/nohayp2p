import argparse
import os
from PIL import Image

# Ejecutar
# python createIcons.py

# Configuración inicial
# Idealmente generado a partir del SVG en 512x512 o mayor
MASTER_ICON = "icon.png"
OUTPUT_DIR = "./"

# Tamaños estándar recomendados para web manifest / PWA
PWA_SIZES = [72, 96, 128, 144, 152, 180, 192, 384, 512]

def generate_pwa_icons():
    if not os.path.exists(MASTER_ICON):
        print(f"Error: No se encuentra la imagen maestra '{MASTER_ICON}'.")
        print("Por favor, exporta o guarda el ícono base en 512x512 píxeles.")
        return

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    try:
        with Image.open(MASTER_ICON) as img:
            # Asegurar formato RGBA para transparencia si aplica
            img = img.convert("RGBA")
            
            for size in PWA_SIZES:
                resized_img = img.resize((size, size), Image.Resampling.LANCZOS)
                iconame = f"{os.path.splitext(MASTER_ICON)[0]}-{size}.png"
                output_path = os.path.join(OUTPUT_DIR, iconame)
                resized_img.save(output_path, "PNG")
                print(f"Generado exitosamente: {output_path}")
                
        print(f"\n¡Todos los íconos PWA se han generado correctamente en la carpeta '{OUTPUT_DIR}'!")
        
    except Exception as e:
        print(f"Ocurrió un error al procesar las imágenes: {e}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Genera los iconos PWA a partir de una imagen maestra.")
    parser.add_argument("master_icon", nargs="?", default=MASTER_ICON, help="Ruta de la imagen maestra.")
    parser.add_argument("output_dir", nargs="?", default=OUTPUT_DIR, help="Carpeta donde se guardarán los iconos.")
    args = parser.parse_args()

    MASTER_ICON = args.master_icon
    OUTPUT_DIR = args.output_dir
    generate_pwa_icons()