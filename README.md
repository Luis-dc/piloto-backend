# SmartTrack Backend

API de SmartTrack para autenticación, consultas de PDV y EPIN, casos puntuales, importaciones BDO y 2CNV y predicciones. El backend corre con Express y MySQL. La aplicación web React/Vite vive en el repositorio `frontend/smarttrack-web`.

## Requisitos

- Node.js 22.12 o superior dentro de la rama 22 y npm. La versión disponible en el equipo de revisión era Node.js 22.14.0 con npm 10.9.2. El lock del frontend requiere Node.js `^20.19.0 || >=22.12.0`.
- Un servidor MySQL y el cliente `mysql` disponibles. El dump de referencia fue exportado desde MySQL 9.1.0. Si el entorno usa otra versión, valida la carga en una instancia de pruebas.
- Los archivos de entrega `Dump20261213.sql` e `inserts para casos puntuales.sql`. Se entregan por separado del repositorio. El primero contiene la estructura de 22 tablas, incluidas las de predicciones. El segundo carga áreas responsables, tipos de caso y sus relaciones.

## 1. Instalar el backend

Abre una terminal en la carpeta `piloto-backend` e instala las versiones del archivo de bloqueo.

```powershell
npm ci
```

El punto de entrada es [`index.js`](index.js). Los comandos `npm start` y `npm run dev` están definidos en [`package.json`](package.json).

## 2. Preparar MySQL

### Crear una base vacía e importar el esquema

Usa `Dump20261213.sql` como esquema de instalación. El dump contiene `DROP TABLE IF EXISTS` y crea las tablas en la base seleccionada por el cliente. **Impórtalo en una base vacía.** Para actualizar una instancia con datos, usa una migración revisada para esa instancia.

En **Símbolo del sistema (`cmd.exe`)**, entra a la carpeta que contiene los dos archivos SQL. Sustituye `C:\ruta\archivos-sql`, `TU_USUARIO_MYSQL`, el host y el puerto según tu entorno. `--password` solicita la clave en la terminal. Los comandos usan `smarttrackdb_local` como nombre de ejemplo.

```cmd
cd /d "C:\ruta\archivos-sql"
mysql --host=127.0.0.1 --port=3306 --user=TU_USUARIO_MYSQL --password --execute="CREATE DATABASE smarttrackdb_local CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
mysql --host=127.0.0.1 --port=3306 --user=TU_USUARIO_MYSQL --password --execute="SHOW TABLES FROM smarttrackdb_local;"
```

Si la base ya existe, elige un nombre nuevo. Continúa cuando `SHOW TABLES` devuelva una lista vacía. Ejecuta primero el comando del dump y, si termina correctamente, carga los catálogos.

```cmd
mysql --host=127.0.0.1 --port=3306 --user=TU_USUARIO_MYSQL --password --default-character-set=utf8mb4 --database=smarttrackdb_local < "Dump20261213.sql"
mysql --host=127.0.0.1 --port=3306 --user=TU_USUARIO_MYSQL --password --default-character-set=utf8mb4 --database=smarttrackdb_local < "inserts para casos puntuales.sql"
```

La cuenta de instalación necesita permisos para crear el esquema y cargar los catálogos. Para ejecutar el backend, usa la cuenta de aplicación autorizada sobre esa base.

### Verificar el esquema y los catálogos

Conéctate a la base que acabas de preparar y ejecuta estas consultas en tu cliente MySQL.

```sql
SHOW TABLES;
SHOW COLUMNS FROM prediction LIKE 'model_run_id';
SELECT COUNT(*) AS areas FROM area_responsable;
SELECT COUNT(*) AS tipos FROM tipo_caso;
SELECT COUNT(*) AS relaciones FROM tipo_caso_area;
```

Comprueba que aparezcan `model_version`, `model_run` y `prediction_evaluation`, que exista `prediction.model_run_id` y que los tres conteos sean mayores que cero.

### Habilitar el primer acceso

La instalación deja `web_user` vacía. Para iniciar sesión, el operador de la base debe aprovisionar un usuario activo con rol `ADMIN` y una contraseña almacenada como hash bcrypt. El alta desde la aplicación requiere una sesión de administración existente.

Para generar el hash en una instalación local, ejecuta este bloque en **PowerShell**, desde `piloto-backend`, después de `npm ci`. Escribe una contraseña propia cuando la terminal la solicite.

```powershell
$claveInicial = Read-Host 'Contraseña inicial de SmartTrack' -AsSecureString
$env:SMARTTRACK_ADMIN_SETUP_PASSWORD = [System.Net.NetworkCredential]::new('', $claveInicial).Password
try {
    node -e "const bcrypt = require('bcryptjs'); console.log(bcrypt.hashSync(process.env.SMARTTRACK_ADMIN_SETUP_PASSWORD, 10))"
} finally {
    Remove-Item -LiteralPath Env:SMARTTRACK_ADMIN_SETUP_PASSWORD
}
```

En la base local seleccionada, sustituye el correo de ejemplo y `HASH_BCRYPT_GENERADO` antes de ejecutar el alta. Para el primer acceso usa el correo elegido y la contraseña que escribiste al generar el hash.

```sql
INSERT INTO web_user (name, email, password_hash, role, region, is_active)
VALUES ('Administrador local', 'admin@example.invalid', 'HASH_BCRYPT_GENERADO', 'ADMIN', NULL, 1);
```

## 3. Configurar el backend

Crea un `.env` en `piloto-backend` con los valores del entorno. Ajusta `DB_NAME` si elegiste otro nombre. `DB_USER` y `DB_PASS` corresponden a la cuenta de aplicación en MySQL. `FRONTEND_URL` debe coincidir con el origen desde el que abres la web, incluido el puerto.

```dotenv
PORT=3000
FRONTEND_URL=http://localhost:5173
DB_HOST=127.0.0.1
DB_PORT=3306
DB_NAME=smarttrackdb_local
DB_USER=TU_USUARIO_APP
DB_PASS=TU_CLAVE_MYSQL
JWT_SECRET=TU_SECRETO_JWT
```

Puedes generar un secreto JWT con `node -p "require('node:crypto').randomBytes(32).toString('hex')"`. Guarda el resultado en `JWT_SECRET` y mantén el `.env` fuera de Git. La conexión se configura en [`db/pool.js`](db/pool.js).

### Funciones que requieren configuración adicional

| Función | Configuración |
| --- | --- |
| Recuperación de contraseña por correo | `MAIL_HOST`, `MAIL_PORT`, `MAIL_SECURE`, `MAIL_USER`, `MAIL_PASS` y `MAIL_FROM`, según el servidor SMTP del entorno. La vigencia se puede configurar con `RESET_PASSWORD_EXPIRES_MINUTES`. |
| Opciones Interesado y Casos puntuales del chatbot | `BOT_INTERESADO_ENABLED=true` y `BOT_CASOS_PUNTUALES_ENABLED=true` habilitan las opciones correspondientes. Para casos puntuales se requieren los catálogos cargados en el paso 2. |
| Carga operativa de BDO y 2CNV | El proceso necesita escribir en `uploads/`. La carga de staging usa `LOAD DATA LOCAL INFILE` y requiere que el MySQL del entorno lo permita. Esto aplica a los CSV que procesa la API después de instalar la base. |
| Predicciones | `PREDICTION_ENABLED=true` habilita la lógica de predicción en el backend. Para obtener resultados debe existir un modelo activo y estar operativo el procesamiento de predicciones del entorno. |

## 4. Arrancar y verificar la API

Desde `piloto-backend` ejecuta:

```powershell
npm start
```

Para desarrollo con recarga automática, usa `npm run dev`. El puerto predeterminado es `3000`. En otra terminal comprueba la conexión con MySQL mediante la ruta de salud.

```powershell
Invoke-RestMethod http://localhost:3000/health
```

La respuesta esperada incluye `ok: true` y `db: up`. Si usaste otro `PORT`, ajusta la URL. La ruta está definida en [`routes/healthRoutes.js`](routes/healthRoutes.js).

## 5. Arrancar la aplicación web

En una segunda terminal, abre la carpeta del frontend `frontend/smarttrack-web`. Crea allí su propio `.env` con la URL de la API.

```dotenv
VITE_API_URL=http://localhost:3000
```

Para mostrar los módulos correspondientes en la interfaz, configura `VITE_GESTIONES_ENABLED=true` o `VITE_PREDICTION_ENABLED=true` según el ambiente. Reinicia Vite después de cambiar su `.env`.

```powershell
npm ci
npm run dev
```

Abre la URL que imprime Vite. Si el origen es distinto del configurado en `FRONTEND_URL`, actualiza esa variable y reinicia el backend. Inicia sesión con el usuario habilitado y verifica que se muestre el menú de administración.
