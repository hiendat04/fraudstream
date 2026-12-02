variable "project_id" {
  type = string
}

variable "region" {
  type = string
}

variable "zone" {
  type = string
}

variable "state_bucket" {
  type = string
}

variable "admin_cidr" {
  type = string
}

variable "ssh_public_key" {
  type = string
}

# ./infra/session.sh pause sets this, and every other apply clears it.
variable "paused" {
  type    = bool
  default = false
}
