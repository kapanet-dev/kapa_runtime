<!-- SPDX-License-Identifier: AGPL-3.0-only -->

Add `kapa_exam` as a workspace sibling and make it part of the default
`sibling_repos` in place of the removed `kapa_edu_1`/`kapa_edu_2`. Configs that
name the removed repositories are rejected; immutable historical manifests that
record them still validate.
