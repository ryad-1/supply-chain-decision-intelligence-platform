# Recompiler le rapport

Le fichier de remise est [rapport_supply_chain.pdf](rapport_supply_chain.pdf). main.tex inclut les sept fichiers de chapters. Les images PNG se trouvent dans figures et leurs sources dans [06_diagrammes](../06_diagrammes/) et [05_captures](../05_captures/). Les MAE proviennent du [compte rendu MLflow](../../docs/report/modeles.md).

Compléter le nom de l’encadrant dans chapters/ouverture.tex. Utiliser la police Calibri disponible avec Office sur Windows ou adapter setmainfont et contrôler la pagination. Depuis ce dossier, avec Tectonic 0.15.0 sur le PATH et une connexion pour le premier chargement des paquets, exécuter les commandes suivantes.

```powershell
tectonic --keep-logs main.tex
if ($LASTEXITCODE -eq 0) { Copy-Item main.pdf rapport_supply_chain.pdf }
```

Avec XeLaTeX, exécuter xelatex main.tex, bibtex main, puis deux fois xelatex main.tex. Le fichier references.bib regroupe les notices et les URL. Tectonic a signalé une modification persistante de main.bbl à la limite des passes. Le contrôle du PDF final confirme 20 pages, 15 figures numérotées, 15 liens bibliographiques et aucun renvoi non résolu.
