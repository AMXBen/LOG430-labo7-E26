# Depuis PowerShell (PC Windows, VPN ETS connectÃ©)
# DÃ©ploie Labo 07 (Coolriel + Kafka) + mises Ã  jour Labo 05 sur la VM LXD

$VM = "vm-benoitamouroux-log430"
$VM_IP = "10.194.32.229"
$LABO5 = "e:\Documents\ETS\LOG430\Lab5\LOG430-labo5-E26"
$LABO7 = "e:\Documents\ETS\LOG430\Lab7\LOG430-labo7-E26"

Write-Host "==> DÃ©marrage VM (si arrÃªtÃ©e)"
lxc start "fiware-1:$VM" 2>$null
Start-Sleep -Seconds 20

Write-Host "==> Pousser labo5 (Kafka/Coolriel changes)"
lxc file push -r "$LABO5\src" "${VM}/root/log430-labo5/"
lxc file push -r "$LABO5\config" "${VM}/root/log430-labo5/"
lxc file push "$LABO5\requirements.txt" "${VM}/root/log430-labo5/requirements.txt"
lxc file push "$LABO5\singleton.py" "${VM}/root/log430-labo5/singleton.py"
lxc file push "$LABO5\docker-compose.yml" "${VM}/root/log430-labo5/docker-compose.yml"
lxc file push "$LABO5\Dockerfile" "${VM}/root/log430-labo5/Dockerfile"
# .env labo5 (contient KAFKA_HOST)
lxc file push "$LABO5\.env" "${VM}/root/log430-labo5/.env"

Write-Host "==> Pousser labo7 (coolriel)"
# CrÃ©er le dossier si absent
lxc exec $VM -- bash -c "mkdir -p /root/log430-labo7/scripts /root/log430-labo7/output"
lxc file push -r "$LABO7\src" "${VM}/root/log430-labo7/"
lxc file push "$LABO7\docker-compose.yml" "${VM}/root/log430-labo7/docker-compose.yml"
lxc file push "$LABO7\Dockerfile" "${VM}/root/log430-labo7/Dockerfile"
lxc file push "$LABO7\requirements.txt" "${VM}/root/log430-labo7/requirements.txt"
lxc file push "$LABO7\.env" "${VM}/root/log430-labo7/.env"
lxc file push "$LABO7\pyproject.toml" "${VM}/root/log430-labo7/pyproject.toml" 2>$null
lxc file push "$LABO7\scripts\vm-deploy-labo7.sh" "${VM}/root/log430-labo7/scripts/vm-deploy-labo7.sh"

Write-Host "==> ExÃ©cuter dÃ©ploiement sur la VM"
lxc exec $VM -- bash -c "chmod +x /root/log430-labo7/scripts/vm-deploy-labo7.sh && /root/log430-labo7/scripts/vm-deploy-labo7.sh"

Write-Host "`nStore Manager : http://${VM_IP}:5000/health-check"
Write-Host "Coolriel logs  : lxc exec $VM -- docker logs coolriel --tail 50"
Write-Host "Kafka          : port 9092 sur la VM"

