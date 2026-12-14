CREATE OR REPLACE VIEW policy_current_user_view AS
SELECT policy_id     AS Poliza,
       product_code  AS Producto,
       policy_status AS Estado,
       annual_premium AS `Prima (S/)`,
       policy_version AS Version,
       event_id      AS Evento,
       CAST(event_time AS DATE)  AS Fecha_evento,
       DATE_FORMAT(event_time, 'HH:mm:ss') AS Hora_evento
FROM policy_current;