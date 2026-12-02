"""Read the logic tree: the branches and the logic tree paths."""

import pandas as pd

from nshmdb.read.connection import Connection


class LogicTreeReader(Connection):
    """Read the logic tree."""

    def branches(self, component: str | None = None) -> pd.DataFrame:
        """Return the branches with their weights and branch parameters.

        Parameters
        ----------
        component : str, optional
            Return the branches of this component only.

        Returns
        -------
        pd.DataFrame
            One row per branch, with the columns ``branch_id``, ``component``,
            ``weight``, ``deformation_model``, ``deformation_model_nshm_id``,
            the other branch parameters and ``nshm_tag``.
        """
        return self._frame(
            """SELECT branch.branch_id, component.name AS component, branch.weight,
                deformation_model.name AS deformation_model,
                deformation_model.nshm_id AS deformation_model_nshm_id,
                branch.time_dependent, branch.b_value, branch.m5_rate,
                branch.scaling_constant, branch.rate_scaling,
                branch.slab_rate_model, branch.slab_depth_surfaces, branch.nshm_tag
            FROM branch
            JOIN component USING (component_id)
            LEFT JOIN deformation_model USING (deformation_model_id)
            WHERE :component IS NULL OR component.name = :component
            ORDER BY branch.branch_id""",
            component=component,
        )

    def paths(self) -> pd.DataFrame:
        """Return the logic tree paths with their weights.

        Returns
        -------
        pd.DataFrame
            One row per path, with the columns ``crustal_branch_id``,
            ``hikurangi_branch_id``, ``puysegur_branch_id``, ``slab_branch_id``
            and ``weight``.
        """
        return self._frame("SELECT * FROM logic_tree_path")
