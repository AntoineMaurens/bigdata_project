# Kubernetes

Aucun manifeste n'a été appliqué : la pipeline tourne en mode `local[*]` dans le pod du service Onyxia
`vscode-pyspark`, que le portail déploie lui-même dans le namespace `user-<username>`. Ce choix est justifié dans le
rapport (3,9 Mo de données : un cluster Spark distribué coûterait plus en démarrage qu'il ne ferait gagner).
