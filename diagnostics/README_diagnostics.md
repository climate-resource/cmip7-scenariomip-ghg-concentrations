# README: diagnostics notebooks

In this folder, you find a simple diagnostics file for each gas produced in this repo.
Each of these files is a jupyter notebook, saved as a .py file using jupytext. This makes sure that .ipynb files can git gitinored, and therefore the plots are not saved.

To run the notebooks, run the following command in your terminal:

```
pixi run jupyter lab
```
to work on your browser, or open the files as jupyter notebooks in your IDE using an extension.

The plots are generated from the final concentrations output and from the intermediate products. Make sure that said intermediate products are being saved in your run.
