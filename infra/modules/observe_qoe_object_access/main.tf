locals {
  prod_targets = {
    for key, dataset in var.managed_datasets : key => { oid = dataset.oid }
    if contains(var.acl_environments, try(dataset.object_tags["environment"], ""))
  }

  viewer_subjects = length(var.viewer_group_oids) == 0 ? [var.everyone_group_oid] : concat(var.viewer_group_oids, var.viewer_user_oids)

  allowed_object_roles = toset(["dataset_viewer", "dataset_editor"])

  object_kinds = { for key, object in var.managed_objects : key => regex("^o:::(dashboard|worksheet|monitor|datastream):", object.oid)[0] }

  forbidden_writer_roles = toset([
    "administrator",
    "apitoken_creator",
    "oauth_token_creator",
    "service_account_creator",
    "share_in_manager",
    "user_deleter",
    "user_inviter",
  ])
}

resource "observe_resource_grants" "qoe" {
  for_each = local.prod_targets

  oid = each.value.oid

  lifecycle {
    prevent_destroy = true
  }

  dynamic "grant" {
    for_each = local.viewer_subjects

    content {
      subject = grant.value
      role    = "dataset_viewer"
    }
  }

  grant {
    subject = var.writer_group_oid
    role    = "dataset_editor"
  }

  dynamic "grant" {
    for_each = var.poweruser_group_oid == null ? [] : [var.poweruser_group_oid]

    content {
      subject = grant.value
      role    = "dataset_editor"
    }
  }

  dynamic "grant" {
    for_each = [for viewer in var.service_account_viewer_grants : viewer.subject if viewer.dataset_key == each.key]

    content {
      subject = grant.value
      role    = "dataset_viewer"
    }
  }
  dynamic "grant" {
    for_each = [for editor in var.named_editor_grants : editor.subject if editor.dataset_key == each.key]

    content {
      subject = grant.value
      role    = "dataset_editor"
    }
  }
}

resource "observe_resource_grants" "objects" {
  for_each = var.managed_objects

  oid = each.value.oid

  lifecycle {
    prevent_destroy = true
  }

  dynamic "grant" {
    for_each = [for subject in concat(local.viewer_subjects, each.value.viewer_oids) : subject if !contains(each.value.editor_oids, subject)]

    content {
      subject = grant.value
      role    = "${local.object_kinds[each.key]}_viewer"
    }
  }

  grant {
    subject = var.writer_group_oid
    role    = "${local.object_kinds[each.key]}_editor"
  }

  dynamic "grant" {
    for_each = each.value.editor_oids

    content {
      subject = grant.value
      role    = "${local.object_kinds[each.key]}_editor"
    }
  }
}
